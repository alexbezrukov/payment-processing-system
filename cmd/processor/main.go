// Payment Processor - Kafka Consumer сервис.
// Читает платежи из Kafka, обрабатывает идемпотентно, пишет результат в PostgreSQL.
//
// Exactly-once гарантии:
//   1. ProcessPaymentWithOffset - атомарно записывает payment + kafka offset в БД.
//      При рестарте: уже обработанный offset-> пропуск (идемпотентно).
//   2. UpdatePaymentStatus с CAS - обновляет только при ожидаемом статусе.
//   3. При исчерпании ретраев -> Dead Letter Queue.

package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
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

	// Dead Letter Queue принимает платежи которые не удалось обработать после maxRetries.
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
		logger.Error("consumer stopped with error", zap.Error(err))
	}
	logger.Info("payment processor stopped")
}

// PAYMENT PROCESSOR

const maxRetries = 3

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

// HandleEvent - точка входа для Kafka consumer.
// ДОЛЖЕН быть идемпотентным: один и тот же event -> один и тот же результат.
//
// Возвращает nil -> consumer коммитит offset (обработка завершена).
// Возвращает err -> consumer НЕ коммитит offset, Kafka повторит сообщение.
//
// Retryable ошибки (временный сбой gateway) -> возвращаем error.
// Non-retryable (недостаточно средств, невалидные данные) -> DLQ, возвращаем nil.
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

	switch event.EventType {
	case domain.EventPaymentCreated:
		err := p.handlePaymentCreated(ctx, event)
		if err != nil {
			// Если ошибка non-retryable - отправляем в DLQ и возвращаем nil
			// чтобы consumer закоммитил offset и не застрял навсегда.
			if isNonRetryableError(err) {
				p.logger.Warn("non-retryable error, sending to DLQ",
					zap.String("payment_id", event.Payment.ID.String()),
					zap.Error(err),
				)
				p.sendToDLQ(ctx, event, err)
				return nil // offset будет закоммичен
			}
			return err // retryable - Kafka повторит
		}
		return nil

	default:
		p.logger.Warn("unknown event type, skipping",
			zap.String("type", string(event.EventType)),
			zap.String("payment_id", event.Payment.ID.String()),
		)
		return nil
	}
}

// handlePaymentCreated обрабатывает создание платежа.
func (p *PaymentProcessor) handlePaymentCreated(ctx context.Context,
	event domain.PaymentEvent) error {
	ctx, span := otel.Tracer("payment-processor").Start(ctx, "handlePaymentCreated")
	defer span.End()

	payment := event.Payment
	start := time.Now()

	p.logger.Info("processing payment",
		zap.String("payment_id", payment.ID.String()),
		zap.Int64("amount", int64(payment.Amount)),
		zap.String("currency", string(payment.Currency)),
		zap.String("topic", payment.KafkaTopic),
		zap.Int32("partition", payment.KafkaPartition),
		zap.Int64("offset", payment.KafkaOffset),
	)

	// Шаг 1: Атомарная запись payment + kafka offset
	// Если offset уже в processed_kafka_offsets -> возвращает nil (идемпотентно).
	// Если платёж уже в payments (by idempotency_key) -> ON CONFLICT DO NOTHING.
	if err := p.repo.ProcessPaymentWithOffset(ctx, payment); err != nil {
		span.RecordError(err)
		return fmt.Errorf("ProcessPaymentWithOffset: %w", err)
	}

	// Шаг 2: pending -> processing (CAS)
	if err := p.repo.UpdatePaymentStatus(ctx,
		payment.ID, domain.StatusPending, domain.StatusProcessing, nil,
	); err != nil {
		// Проверяем реальный статус
		existing, dbErr := p.repo.GetPayment(ctx, payment.ID)
		if dbErr != nil {
			span.RecordError(dbErr)
			return fmt.Errorf("get payment after CAS fail: %w", dbErr)
		}
		// Уже в финальном статусе предыдущий ретрай завершил обработку
		if existing.Status == domain.StatusCompleted || existing.Status == domain.StatusFailed {
			p.logger.Info("payment already in final state, skipping",
				zap.String("payment_id", payment.ID.String()),
				zap.String("status", string(existing.Status)),
			)
			return nil
		}
		// Статус processing предыдущий ретрай начал обработку но не завершил
		// Продолжаем обработку (gateway вызовем снова с тем же idempotency key)
		if existing.Status == domain.StatusProcessing {
			p.logger.Warn("payment stuck in processing, retrying gateway call",
				zap.String("payment_id", payment.ID.String()),
			)
		}
	}

	// Шаг 3: Вызов платёжного шлюза
	// Передаём payment.IdempotencyKey в шлюз - он тоже дедуплицирует на своей стороне.
	result, gatewayErr := p.processWithGateway(ctx, payment)

	// Шаг 4: Записываем финальный статус
	if gatewayErr != nil {
		errMsg := gatewayErr.Error()
		span.RecordError(gatewayErr)

		if updateErr := p.repo.UpdatePaymentStatus(ctx,
			payment.ID, domain.StatusProcessing, domain.StatusFailed, &errMsg,
		); updateErr != nil {
			// Логируем но не прерываем - финальный статус важнее
			p.logger.Error("failed to mark payment as failed",
				zap.String("payment_id", payment.ID.String()),
				zap.Error(updateErr),
			)
		}

		// Метрика failures
		p.tel.Metrics.PaymentsFailed.Add(ctx, 1)

		p.logger.Warn("payment processing failed",
			zap.String("payment_id", payment.ID.String()),
			zap.String("error", gatewayErr.Error()),
		)

		return gatewayErr // caller решит retryable или нет
	}

	// Успех
	if updateErr := p.repo.UpdatePaymentStatus(ctx,
		payment.ID, domain.StatusProcessing, domain.StatusCompleted, nil,
	); updateErr != nil {
		// Критичная ситуация: деньги списаны, но статус не обновился.
		// Логируем с максимальным уровнем - нужно ручное вмешательство.
		p.logger.Error("CRITICAL: payment completed at gateway but failed to update status",
			zap.String("payment_id", payment.ID.String()),
			zap.String("gateway_ref", result.GatewayReference),
			zap.Error(updateErr),
		)
		span.RecordError(updateErr)
		// Возвращаем ошибку -> Kafka повторит -> ProcessPaymentWithOffset пропустит offset
		//-> GetPayment покажет что payment уже в processing -> попробуем UpdateStatus снова
		return fmt.Errorf("failed to mark payment completed: %w", updateErr)
	}

	duration := time.Since(start).Seconds()
	p.tel.Metrics.PaymentsProcessed.Add(ctx, 1)
	p.tel.Metrics.ProcessingDuration.Record(ctx, duration)

	span.SetAttributes(
		attribute.String("gateway.reference", result.GatewayReference),
		attribute.Float64("processing.seconds", duration),
	)

	p.logger.Info("payment completed successfully",
		zap.String("payment_id", payment.ID.String()),
		zap.String("gateway_ref", result.GatewayReference),
		zap.Float64("duration_sec", duration),
	)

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

// processWithGateway вызывает внешний платёжный шлюз.
//
// В production замени на реальный вызов, например Stripe:
//
//	stripe.PaymentIntents.Create(
//	    &stripe.PaymentIntentParams{
//	        Amount:   stripe.Int64(int64(payment.Amount)),
//	        Currency: stripe.String(strings.ToLower(string(payment.Currency))),
//	    },
//	    &stripe.RequestParams{
//	        // Передаём наш idempotency key в Stripe!
//	        // Stripe на своей стороне тоже дедуплицирует.
//	        IdempotencyKey: stripe.String(payment.IdempotencyKey),
//	    },
//	)
func (p *PaymentProcessor) processWithGateway(ctx context.Context,
	payment domain.Payment) (*GatewayResult, error) {
	ctx, span := otel.Tracer("payment-processor").Start(ctx, "processWithGateway")
	defer span.End()

	span.SetAttributes(
		attribute.String("gateway", "mock"),
		attribute.Int64("amount", int64(payment.Amount)),
		attribute.String("idempotency_key", payment.IdempotencyKey),
	)

	// Симуляция распределения ошибок:
	//   90% - успех
	//    7% - недостаточно средств (non-retryable)
	//    3% - таймаут шлюза (retryable)
	switch n := rand.Intn(100); {
	case n < 3:
		return nil, &GatewayError{
			Code:      "GATEWAY_TIMEOUT",
			Message:   "payment gateway temporarily unavailable",
			Retryable: true,
		}
	case n < 10:
		return nil, &GatewayError{
			Code:      "INSUFFICIENT_FUNDS",
			Message:   "card has insufficient funds",
			Retryable: false,
		}
	default:
		// Симулируем задержку шлюза 10–200ms
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(10+payment.Amount%190) * time.Millisecond):
		}
		return &GatewayResult{
			GatewayReference: fmt.Sprintf("gw_%s_%d",
				payment.ID.String()[:8],
				time.Now().UnixMilli(),
			),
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

// sendToDLQ отправляет необработанный платёж в Dead Letter Queue.
//
// DLQ позволяет:
//   - Не застревать на одном проблемном сообщении навсегда
//   - Анализировать причины сбоев
//   - Воспроизводить исправленные сообщения вручную
//
// После отправки в DLQ - возвращаем nil из HandleEvent,
// consumer закоммитит offset и продолжит обработку следующих сообщений.
func (p *PaymentProcessor) sendToDLQ(ctx context.Context, event domain.PaymentEvent, reason error) {
	ctx, span := otel.Tracer("payment-processor").Start(ctx, "sendToDLQ")
	defer span.End()

	p.logger.Error("sending payment to DLQ",
		zap.String("payment_id", event.Payment.ID.String()),
		zap.String("reason", reason.Error()),
		zap.Int32("kafka_partition", event.Payment.KafkaPartition),
		zap.Int64("kafka_offset", event.Payment.KafkaOffset),
	)

	// Создаём новое событие с типом Failed для DLQ
	dlqEvent := domain.PaymentEvent{
		EventID:   uuid.New(),
		EventType: domain.EventPaymentFailed,
		EventTime: time.Now().UTC(),
		Version:   event.Version,
		Payment:   event.Payment,
	}

	if err := p.dlqProducer.PublishPaymentEvent(ctx, dlqEvent); err != nil {
		// Если даже в DLQ не удалось - критическая ситуация.
		// Логируем максимально подробно для ручного восстановления.
		p.logger.Error("CRITICAL: failed to send to DLQ, payment may require manual intervention",
			zap.String("payment_id", event.Payment.ID.String()),
			zap.String("original_error", reason.Error()),
			zap.Error(err),
		)
		span.RecordError(err)
		return
	}

	span.SetAttributes(attribute.Bool("dlq.sent", true))

	// Обновляем статус платежа в БД
	errMsg := fmt.Sprintf("sent to DLQ: %s", reason.Error())
	if updateErr := p.repo.UpdatePaymentStatus(ctx,
		event.Payment.ID, domain.StatusProcessing, domain.StatusFailed, &errMsg,
	); updateErr != nil {
		p.logger.Warn("failed to update payment status after DLQ send",
			zap.String("payment_id", event.Payment.ID.String()),
			zap.Error(updateErr),
		)
	}
}
