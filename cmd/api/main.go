// API платежей — HTTP-сервис для создания и получения платежей.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
	repo   *postgres.Repository
	tel    *telemetry.Telemetry
	logger *zap.Logger
	server *http.Server
}

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.LoadAPIConfig()
	if err != nil {
		logger.Fatal("invalid config", zap.Error(err))
	}

	// Трассировка и метрики: OpenTelemetry и Prometheus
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
	defer repo.DB().Close()
	repo.DB().SetMaxOpenConns(cfg.Postgres.MaxOpenConns)
	repo.DB().SetMaxIdleConns(cfg.Postgres.MaxIdleConns)
	repo.DB().SetConnMaxLifetime(cfg.Postgres.ConnMaxLifetime)
	repo.DB().SetConnMaxIdleTime(cfg.Postgres.ConnMaxIdleTime)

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

	// ПУБЛИКАЦИЯ СОБЫТИЙ ИЗ OUTBOX
	// Горутина периодически читает outbox_events и публикует события в Kafka.
	// Гарантирует доставку даже если Kafka была недоступна в момент создания платежа.
	outboxPublisher := postgres.NewOutboxPublisher(
		repo,
		func(ctx context.Context, event domain.PaymentEvent) error {
			return producer.PublishPaymentEvent(ctx, event)
		},
		logger,
		cfg.Postgres.OutboxPollInterval,
		cfg.Postgres.OutboxBatchSize,
	)

	// HTTP-СЕРВЕР
	api := &APIServer{
		repo:   repo,
		tel:    tel,
		logger: logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /payments", api.handleCreatePayment)
	mux.HandleFunc("GET /payments/{id}", api.handleGetPayment)
	mux.HandleFunc("GET /health", api.handleHealth)

	// HTTPMiddleware записывает span и длительность каждого HTTP-запроса.
	wrappedMux := telemetry.HTTPMiddleware(tel.Metrics)(mux)

	api.server = &http.Server{
		Addr:         cfg.HTTP.ListenAddr,
		Handler:      wrappedMux,
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
		IdleTimeout:  cfg.HTTP.IdleTimeout,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	outboxDone := make(chan struct{})
	shutdownDone := make(chan struct{})

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		<-sigCh
		logger.Info("shutdown signal received")
		cancel()
	}()

	// Публикация событий из outbox
	go func() {
		defer close(outboxDone)
		if err := outboxPublisher.Run(ctx); err != nil {
			logger.Error("outbox publisher stopped", zap.Error(err))
		}
	}()

	// Завершение работы сервера по сигналу
	go func() {
		defer close(shutdownDone)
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
	<-shutdownDone
	<-outboxDone
	logger.Info("payment API stopped")
}

// ОБРАБОТЧИКИ HTTP-ЗАПРОСОВ

func (a *APIServer) handleCreatePayment(w http.ResponseWriter, r *http.Request) {
	ctx, span := otel.Tracer("payment-api").Start(r.Context(), "handleCreatePayment")
	defer span.End()

	idempotencyKey := r.Header.Get("Idempotency-Key")
	if idempotencyKey == "" {
		a.writeError(w, http.StatusBadRequest, "Idempotency-Key header is required")
		return
	}

	// Проверяем запрос до чтения кеша: прежний ключ не должен подменять
	// запрос с другой суммой или получателем результатом старой операции.
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var req domain.CreatePaymentRequest
	if err := decoder.Decode(&req); err != nil {
		a.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		a.writeError(w, http.StatusBadRequest, "body must contain one JSON object")
		return
	}
	req.IdempotencyKey = idempotencyKey
	if err := req.Validate(); err != nil {
		a.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	payment := domain.NewPayment(req)
	event := kafka.CreatePaymentEvent(payment, domain.EventPaymentCreated)
	err := a.repo.InsertPaymentWithOutbox(ctx, payment, event)
	if errors.Is(err, postgres.ErrDuplicateIdempotencyKey) {
		a.replayPayment(w, r.WithContext(ctx), req)
		return
	}
	if err != nil {
		a.logger.Error("failed to create payment", zap.Error(err))
		span.RecordError(err)
		a.writeError(w, http.StatusInternalServerError, "failed to create payment")
		return
	}

	a.tel.Metrics.PaymentsCreated.Add(ctx, 1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(domain.NewPaymentResponse(payment))
}

// При конфликте INSERT ждёт завершения конкурирующей транзакции. К моменту
// вызова этого метода платёж, исходный ответ и событие outbox уже сохранены.
func (a *APIServer) replayPayment(w http.ResponseWriter, r *http.Request, req domain.CreatePaymentRequest) {
	ctx := r.Context()
	payment, err := a.repo.GetPaymentByIdempotencyKey(ctx, req.IdempotencyKey)
	if err != nil {
		a.logger.Error("failed to load original payment", zap.Error(err))
		a.writeError(w, http.StatusInternalServerError, "failed to load original payment")
		return
	}
	if !payment.MatchesRequest(req) {
		a.writeError(w, http.StatusConflict, "idempotency key was already used with a different request")
		return
	}

	record, err := a.repo.GetIdempotencyRecord(ctx, req.IdempotencyKey)
	if err != nil {
		a.logger.Error("failed to load cached response", zap.Error(err))
		a.writeError(w, http.StatusInternalServerError, "failed to load cached response")
		return
	}
	// Кеш может истечь или быть удалён. Уникальный ключ в таблице payments
	// по-прежнему запрещает второй платёж; восстанавливаем исходный ответ со статусом pending.
	payment.Status = domain.StatusPending
	payment.ProcessedAt = nil
	payment.ErrorMessage = nil
	response, err := json.Marshal(domain.NewPaymentResponse(*payment))
	if err != nil {
		a.writeError(w, http.StatusInternalServerError, "failed to encode response")
		return
	}
	if record != nil && len(record.Response) > 0 {
		response = record.Response
	}

	a.tel.Metrics.DuplicatesBlocked.Add(ctx, 1)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Idempotent-Replayed", "true")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(response)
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

	resp := domain.NewPaymentResponse(*payment)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (a *APIServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "service": "payment-api"})
}

// ТИПЫ ОТВЕТОВ

type ErrorResponse struct {
	Error string `json:"error"`
}

func (a *APIServer) writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorResponse{Error: message})
}
