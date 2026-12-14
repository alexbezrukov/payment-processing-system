// Payment Processor - Kafka Consumer сервис.
// Читает платежи из Kafka, обрабатывает идемпотентно, пишет результат в PostgreSQL.
//
// Exactly-once гарантии:
//   1. The final payment result and Kafka offset commit together in PostgreSQL.
//   2. Retries reuse the same gateway idempotency key.
//   3. Confirmed rejections go to DLQ; uncertain outcomes remain retryable.

package main

import (
	"context"
	"errors"
	"fmt"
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

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.LoadProcessorConfig()
	if err != nil {
		logger.Fatal("invalid config", zap.Error(err))
	}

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

	logger.Info("telemetry initialized", zap.String("metrics_port", cfg.Telemetry.MetricsPort))

	repo, err := postgres.NewRepository(cfg.Postgres.DSN, logger)
	if err != nil {
		logger.Fatal("failed to connect to postgres", zap.Error(err))
	}
	defer repo.DB().Close()
	repo.DB().SetMaxOpenConns(cfg.Postgres.MaxOpenConns)
	repo.DB().SetMaxIdleConns(cfg.Postgres.MaxIdleConns)
	repo.DB().SetConnMaxLifetime(cfg.Postgres.ConnMaxLifetime)
	repo.DB().SetConnMaxIdleTime(cfg.Postgres.ConnMaxIdleTime)

	// Dead Letter Queue receives confirmed, non-retryable gateway rejections.
	// Оператор может потом проанализировать и воспроизвести.
	dlqProducer, err := kafka.NewProducer(
		kafka.DefaultProducerConfig(cfg.Kafka.Brokers, cfg.Kafka.DLQTopic),
		logger,
	)
	if err != nil {
		logger.Fatal("failed to create dlq producer", zap.Error(err))
	}
	defer dlqProducer.Close()

	processor := NewPaymentProcessor(repo, dlqProducer, tel, logger)

	consumer, err := kafka.NewConsumer(
		kafka.ConsumerConfig{
			Brokers:           cfg.Kafka.Brokers,
			Topic:             cfg.Kafka.Topic,
			GroupID:           cfg.Kafka.ConsumerGroupID,
			MaxPollIntervalMs: cfg.Kafka.MaxPollIntervalMs,
			SessionTimeoutMs:  cfg.Kafka.SessionTimeoutMs,
			FetchMinBytes:     1,
			FetchMaxWaitMs:    500,
		},
		processor.HandleEvent,
		logger,
	)
	if err != nil {
		logger.Fatal("failed to create consumer", zap.Error(err))
	}

	// RUN
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
		<-sigCh
		logger.Info("shutdown signal received")
		cancel()
	}()

	logger.Info("payment processor started",
		zap.String("topic", cfg.Kafka.Topic),
		zap.String("group_id", cfg.Kafka.ConsumerGroupID),
		zap.String("metrics", cfg.Telemetry.MetricsPort),
	)

	if err := consumer.Run(ctx); err != nil {
		return fmt.Errorf("consumer stopped: %w", err)
	}
	logger.Info("payment processor stopped")
	return nil
}

// PAYMENT PROCESSOR

// PaymentProcessor - бизнес-логика обработки платежей.
type PaymentProcessor struct {
	repo        *postgres.Repository
	dlqProducer *kafka.Producer
	tel         *telemetry.Telemetry
	logger      *zap.Logger
}

func NewPaymentProcessor(
	repo *postgres.Repository,
	dlqProducer *kafka.Producer,
	tel *telemetry.Telemetry,
	logger *zap.Logger,
) *PaymentProcessor {
	return &PaymentProcessor{
		repo:        repo,
		dlqProducer: dlqProducer,
		tel:         tel,
		logger:      logger,
	}
}

// HandleEvent returns nil only after a final result is durably recorded.
// Any error keeps the Kafka message uncommitted.
func (p *PaymentProcessor) HandleEvent(ctx context.Context, event domain.PaymentEvent) error {
	ctx, span := otel.Tracer("payment-processor").Start(ctx, "HandleEvent")
	defer span.End()

	span.SetAttributes(
		attribute.String("event.type", string(event.EventType)),
		attribute.String("payment.id", event.Payment.ID.String()),
		attribute.String("idempotency.key", event.Payment.IdempotencyKey),
		attribute.Int("kafka.partition", int(event.Payment.KafkaPartition)),
		attribute.Int64("kafka.offset", event.Payment.KafkaOffset),
	)

	if event.Version != 1 || event.EventType != domain.EventPaymentCreated {
		return fmt.Errorf("unsupported payment event: version=%d type=%s", event.Version, event.EventType)
	}
	return p.handlePaymentCreated(ctx, event)
}

// handlePaymentCreated uses the database as the source of truth. Kafka carries
// a copy of the request, but cannot override an existing payment's amount or key.
func (p *PaymentProcessor) handlePaymentCreated(ctx context.Context, event domain.PaymentEvent) error {
	start := time.Now()
	stored, err := p.repo.GetPayment(ctx, event.Payment.ID)
	if err != nil {
		return fmt.Errorf("load payment: %w", err)
	}
	if !stored.MatchesRequest(domain.CreatePaymentRequest{
		IdempotencyKey: event.Payment.IdempotencyKey,
		Amount:         event.Payment.Amount, Currency: event.Payment.Currency,
		Source: event.Payment.Source, Destination: event.Payment.Destination,
		Metadata: event.Payment.Metadata,
	}) {
		return errors.New("event does not match the stored payment")
	}

	payment := *stored
	payment.KafkaTopic = event.Payment.KafkaTopic
	payment.KafkaPartition = event.Payment.KafkaPartition
	payment.KafkaOffset = event.Payment.KafkaOffset
	if payment.Status == domain.StatusCompleted || payment.Status == domain.StatusFailed {
		// An outbox replay may have a new Kafka offset. Do not call the gateway.
		return p.repo.ProcessPaymentWithOffset(ctx, payment)
	}

	if payment.Status == domain.StatusPending {
		if err := p.repo.UpdatePaymentStatus(ctx, payment.ID,
			domain.StatusPending, domain.StatusProcessing, nil); err != nil {
			return err
		}
	} else if payment.Status != domain.StatusProcessing {
		return fmt.Errorf("unexpected payment status %s", payment.Status)
	}

	result, gatewayErr := p.processWithGateway(ctx, payment)
	if gatewayErr != nil {
		if !isNonRetryableError(gatewayErr) {
			// A timeout is an UNKNOWN result, not a confirmed rejection.
			// Leave the payment processing and reuse the same gateway key.
			return gatewayErr
		}
		payment.Status = domain.StatusFailed
		reason := gatewayErr.Error()
		payment.ErrorMessage = &reason
		event.Payment = payment
		if err := p.sendToDLQ(ctx, event, gatewayErr); err != nil {
			return err
		}
	} else {
		payment.Status = domain.StatusCompleted
		payment.ErrorMessage = nil
	}

	// Only now is the business result known. Save result + offset atomically.
	if err := p.repo.ProcessPaymentWithOffset(ctx, payment); err != nil {
		return fmt.Errorf("save payment result and offset: %w", err)
	}
	if gatewayErr != nil {
		p.tel.Metrics.PaymentsFailed.Add(ctx, 1)
	} else {
		p.tel.Metrics.PaymentsProcessed.Add(ctx, 1)
		p.logger.Info("payment completed", zap.String("payment_id", payment.ID.String()),
			zap.String("gateway_reference", result.GatewayReference))
	}
	p.tel.Metrics.ProcessingDuration.Record(ctx, time.Since(start).Seconds())
	return nil
}

// PAYMENT GATEWAY

// GatewayResult - результат успешного платежа от шлюза.
type GatewayResult struct {
	GatewayReference string // Идентификатор транзакции в системе шлюза
}

// GatewayError - ошибка от платёжного шлюза.
type GatewayError struct {
	Code      string // "INSUFFICIENT_FUNDS", "CARD_BLOCKED", "GATEWAY_TIMEOUT", etc.
	Message   string
	Retryable bool
}

func (e *GatewayError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// processWithGateway is a deterministic teaching stub; it moves no money.
// A real gateway MUST persist results by idempotency key across processes and
// restarts. A stable string alone is not a substitute for that gateway contract.
func (p *PaymentProcessor) processWithGateway(ctx context.Context, payment domain.Payment) (*GatewayResult, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(time.Duration(10+payment.Amount%190) * time.Millisecond):
	}

	switch payment.Source {
	case "card_insufficient_funds":
		return nil, &GatewayError{
			Code: "INSUFFICIENT_FUNDS", Message: "card has insufficient funds", Retryable: false,
		}
	case "card_gateway_timeout":
		return nil, &GatewayError{
			Code: "GATEWAY_TIMEOUT", Message: "payment gateway temporarily unavailable", Retryable: true,
		}
	default:
		return &GatewayResult{
			GatewayReference: "gw_" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(payment.IdempotencyKey)).String(),
		}, nil
	}
}

// isNonRetryableError возвращает true если ошибку нет смысла ретраить.
// Non-retryable: недостаточно средств, карта заблокирована, неверные данные.
// Retryable: таймаут, временная недоступность шлюза.
func isNonRetryableError(err error) bool {
	var ge *GatewayError
	if errors.As(err, &ge) {
		return !ge.Retryable
	}
	// Всё остальное считаем retryable по умолчанию
	return false
}

// sendToDLQ waits for delivery confirmation. If it fails, the original
// message remains uncommitted. A crash can still duplicate DLQ events, so the
// original EventID is retained for downstream deduplication.
func (p *PaymentProcessor) sendToDLQ(ctx context.Context, event domain.PaymentEvent, reason error) error {
	event.EventType = domain.EventPaymentFailed
	event.Payment.Status = domain.StatusFailed
	message := reason.Error()
	event.Payment.ErrorMessage = &message
	if err := p.dlqProducer.PublishPaymentEvent(ctx, event); err != nil {
		return fmt.Errorf("publish rejected payment to DLQ: %w", err)
	}
	return nil
}
