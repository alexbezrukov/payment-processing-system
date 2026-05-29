// Payment API - HTTP сервис для создания и получения платежей.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"payment-system/config"
	"payment-system/internal/domain"
	"payment-system/internal/kafka"
	"payment-system/internal/postgres"
	"payment-system/internal/telemetry"
)

// APIServer содержит все зависимости сервиса.
type APIServer struct {
	repo     *postgres.Repository
	producer *kafka.Producer
	tel      *telemetry.Telemetry
	logger   *zap.Logger
	server   *http.Server
}

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.LoadAPIConfig()
	if err != nil {
		logger.Fatal("invalid config", zap.Error(err))
	}

	// OpenTelemetry + Prometheus
	// Инициализируем ПЕРВЫМ - до любых других компонентов.
	tel, err := telemetry.New(telemetry.Config{
		ServiceName:    cfg.Telemetry.ServiceName,
		ServiceVersion: cfg.Telemetry.ServiceVersion,
		Environment:    cfg.Telemetry.Environment,
		MetricsPort:    cfg.Telemetry.MetricsPort,
	})
	if err != nil {
		logger.Fatal("failed to init telemetry", zap.Error(err))
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tel.Shutdown(shutdownCtx)
	}()

	logger.Info("telemetry initialized",
		zap.String("metrics_port", cfg.Telemetry.MetricsPort),
	)

	repo, err := postgres.NewRepository(cfg.Postgres.DSN, logger)
	if err != nil {
		logger.Fatal("failed to connect to postgres", zap.Error(err))
	}

	producer, err := kafka.NewProducer(kafka.ProducerConfig{
		Brokers:           cfg.Kafka.Brokers,
		Topic:             cfg.Kafka.Topic,
		EnableIdempotence: cfg.Kafka.EnableIdempotence,
		CompressionType:   "snappy",
		LingerMs:          cfg.Kafka.ProducerLingerMs,
		BatchSize:         cfg.Kafka.ProducerBatchSizeBytes,
	}, logger)
	if err != nil {
		logger.Fatal("failed to create kafka producer", zap.Error(err))
	}
	defer producer.Close()

	// OUTBOX PUBLISHER
	// Горутина, которая поллит outbox_events и публикует в Kafka.
	// Гарантирует доставку даже если Kafka была недоступна в момент создания платежа.
	outboxPublisher := postgres.NewOutboxPublisher(
		repo,
		func(ctx context.Context, event domain.PaymentEvent) error {
			return producer.PublishPaymentEvent(ctx, event)
		},
		logger,
	)

	// HTTP SERVER
	api := &APIServer{
		repo:     repo,
		producer: producer,
		tel:      tel,
		logger:   logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /payments", api.handleCreatePayment)
	mux.HandleFunc("GET /payments/{id}", api.handleGetPayment)
	mux.HandleFunc("GET /health", api.handleHealth)

	// HTTPMiddleware: каждый запрос -> span + latency histogram
	wrappedMux := telemetry.HTTPMiddleware(tel.Metrics)(mux)

	api.server = &http.Server{
		Addr:         cfg.HTTP.ListenAddr,
		Handler:      wrappedMux,
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
		IdleTimeout:  cfg.HTTP.IdleTimeout,
	}

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		<-sigCh
		logger.Info("shutdown signal received")
		cancel()
	}()

	// Outbox publisher
	go func() {
		if err := outboxPublisher.Run(ctx); err != nil {
			logger.Error("outbox publisher stopped", zap.Error(err))
		}
	}()

	// Shutdown сервера по сигналу
	go func() {
		<-ctx.Done()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.HTTP.ShutdownTimeout)
		defer shutdownCancel()
		if err := api.server.Shutdown(shutdownCtx); err != nil {
			logger.Error("server shutdown error", zap.Error(err))
		}
	}()

	logger.Info("payment API started",
		zap.String("addr", cfg.HTTP.ListenAddr),
		zap.String("metrics", cfg.Telemetry.MetricsPort),
	)

	if err := api.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatal("server failed", zap.Error(err))
	}
	logger.Info("payment API stopped")
}

// HTTP HANDLERS

func (a *APIServer) handleCreatePayment(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	start := time.Now()

	ctx, span := otel.Tracer("payment-api").Start(ctx, "handleCreatePayment")
	defer span.End()

	// Idempotency-Key
	idempotencyKey := r.Header.Get("Idempotency-Key")
	if idempotencyKey == "" {
		a.writeError(w, http.StatusBadRequest, "Idempotency-Key header is required")
		return
	}
	span.SetAttributes(attribute.String("idempotency.key", idempotencyKey))

	// Проверяем кеш
	existing, err := a.repo.GetIdempotencyRecord(ctx, idempotencyKey)
	if err != nil {
		a.logger.Error("failed to check idempotency key", zap.Error(err))
		span.RecordError(err)
		a.writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if existing != nil {
		// Счётчик заблокированных дубликатов - exactly-once в действии.
		// Видно в Grafana: payments_duplicates_blocked_total
		a.tel.Metrics.DuplicatesBlocked.Add(ctx, 1)
		span.SetAttributes(attribute.Bool("duplicate", true))

		a.logger.Info("returning cached idempotency response",
			zap.String("key", idempotencyKey),
			zap.String("payment_id", existing.PaymentID.String()),
		)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Idempotent-Replayed", "true")
		w.WriteHeader(http.StatusOK)
		if existing.Response != nil {
			_, _ = w.Write(existing.Response)
		}
		return
	}

	// Парсим и валидируем
	var req domain.CreatePaymentRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		a.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	req.IdempotencyKey = idempotencyKey
	if err := req.Validate(); err != nil {
		a.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	span.SetAttributes(
		attribute.Int64("payment.amount", int64(req.Amount)),
		attribute.String("payment.currency", string(req.Currency)),
	)

	// Создаём платёж
	payment := domain.NewPayment(req)
	span.SetAttributes(attribute.String("payment.id", payment.ID.String()))

	// InsertPaymentWithOutbox:
	//   1. INSERT payment
	//   2. INSERT outbox_event
	// 	 одна PostgreSQL транзакция
	// Outbox publisher опубликует event в Kafka асинхронно.
	event := kafka.CreatePaymentEvent(payment, domain.EventPaymentCreated)
	if err := a.repo.InsertPaymentWithOutbox(ctx, payment, event); err != nil {
		if errors.Is(err, postgres.ErrDuplicateIdempotencyKey) {
			a.tel.Metrics.DuplicatesBlocked.Add(ctx, 1)
			a.writeError(w, http.StatusConflict, "payment with this idempotency key already exists")
			return
		}
		a.logger.Error("failed to create payment",
			zap.Error(err),
			zap.String("payment_id", payment.ID.String()),
		)
		span.RecordError(err)
		a.writeError(w, http.StatusInternalServerError, "failed to create payment")
		return
	}

	// Метрики
	// payments_created_total - счётчик в Prometheus/Grafana
	a.tel.Metrics.PaymentsCreated.Add(ctx, 1)
	// payment_processing_duration_seconds - histogram для p50/p95/p99
	a.tel.Metrics.ProcessingDuration.Record(ctx, time.Since(start).Seconds())

	// Ответ клиенту
	response := PaymentResponse{
		ID:             payment.ID,
		IdempotencyKey: payment.IdempotencyKey,
		Amount:         int64(payment.Amount),
		Currency:       string(payment.Currency),
		Status:         string(payment.Status),
		CreatedAt:      payment.CreatedAt,
	}
	responseBytes, _ := json.Marshal(response)

	// Кешируем ответ для будущих повторных запросов с тем же ключом
	go func() {
		cacheCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := a.repo.UpdateIdempotencyResponse(cacheCtx, idempotencyKey, payment.Status, responseBytes); err != nil {
			a.logger.Warn("failed to cache idempotency response", zap.Error(err))
		}
	}()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(responseBytes)
}

func (a *APIServer) handleGetPayment(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	ctx, span := otel.Tracer("payment-api").Start(ctx, "handleGetPayment")
	defer span.End()

	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		a.writeError(w, http.StatusBadRequest, "invalid payment ID")
		return
	}
	span.SetAttributes(attribute.String("payment.id", id.String()))

	payment, err := a.repo.GetPayment(ctx, id)
	if err != nil {
		if errors.Is(err, postgres.ErrPaymentNotFound) {
			a.writeError(w, http.StatusNotFound, "payment not found")
			return
		}
		a.logger.Error("failed to get payment", zap.Error(err))
		span.RecordError(err)
		a.writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	resp := PaymentResponse{
		ID:             payment.ID,
		IdempotencyKey: payment.IdempotencyKey,
		Amount:         int64(payment.Amount),
		Currency:       string(payment.Currency),
		Status:         string(payment.Status),
		CreatedAt:      payment.CreatedAt,
		ProcessedAt:    payment.ProcessedAt,
	}
	if payment.ErrorMessage != nil {
		resp.ErrorMessage = *payment.ErrorMessage
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (a *APIServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "service": "payment-api"})
}

// RESPONSE TYPES

type PaymentResponse struct {
	ID             uuid.UUID  `json:"id"`
	IdempotencyKey string     `json:"idempotency_key"`
	Amount         int64      `json:"amount"`
	Currency       string     `json:"currency"`
	Status         string     `json:"status"`
	ErrorMessage   string     `json:"error_message,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	ProcessedAt    *time.Time `json:"processed_at,omitempty"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

func (a *APIServer) writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorResponse{Error: message})
}
