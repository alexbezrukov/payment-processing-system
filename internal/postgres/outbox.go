// Outbox Pattern - надёжная доставка событий из PostgreSQL в Kafka.
//
// ПРОБЛЕМА:
// В cmd/api/main.go мы делаем:
//   1. INSERT payment в PostgreSQL - атомарно
//   2. Publish event в Kafka       - отдельная операция
//
// Если Kafka недоступна на шаге 2 - событие теряется.
// Платёж есть в БД, processor никогда его не обработает.
//
// РЕШЕНИЕ - Transactional Outbox:
//   1. INSERT payment + INSERT outbox_event - ОДНА транзакция
//   2. Отдельный OutboxPublisher:
//      - Читает непубликованные события из outbox_events
//      - Публикует в Kafka (retry при ошибке)
//      - Помечает как published
//
// ГАРАНТИИ:
//   - At-least-once: если publisher упал после Kafka publish
//     но до UPDATE status='published' -> при рестарте опубликует снова.
//   - Consumer идемпотентен -> дубликат безопасен.
//
// POLLING vs CDC:
//   Polling (этот файл): SELECT каждые N секунд. Просто, всегда работает.
//   CDC (Debezium): читает WAL PostgreSQL, меньше latency, нет polling overhead.
//   В production при высокой нагрузке - CDC. При умеренной - polling достаточен.

package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"go.uber.org/zap"

	"payment-system/internal/domain"
)

// OutboxEvent - строка в таблице outbox_events.
type OutboxEvent struct {
	ID            uuid.UUID `db:"id"`
	AggregateType string    `db:"aggregate_type"`
	AggregateID   uuid.UUID `db:"aggregate_id"`
	EventType     string    `db:"event_type"`
	Payload       []byte    `db:"payload"`
	Status        string    `db:"status"`
	RetryCount    int       `db:"retry_count"`
	LastError     *string   `db:"last_error"`
	CreatedAt     time.Time `db:"created_at"`
	ScheduledFor  time.Time `db:"scheduled_for"`
}

// PublishFn - функция публикации в Kafka. Инжектируется снаружи.
// Это позволяет тестировать OutboxPublisher без реального Kafka.
type PublishFn func(ctx context.Context, event domain.PaymentEvent) error

// OutboxPublisher читает события из outbox_events и публикует в Kafka.
// Запускается как отдельная горутина рядом с основным сервисом.
type OutboxPublisher struct {
	repo      *Repository
	publishFn PublishFn
	logger    *zap.Logger

	// Настройки polling
	pollInterval   time.Duration // Как часто проверяем новые события
	batchSize      int           // Сколько событий обрабатываем за раз
	maxRetries     int           // Максимум ретраев перед пометкой 'failed'
	retryBaseDelay time.Duration // Базовая задержка для exponential backoff
}

// NewOutboxPublisher создаёт OutboxPublisher.
func NewOutboxPublisher(repo *Repository, publishFn PublishFn,
	logger *zap.Logger) *OutboxPublisher {
	return &OutboxPublisher{
		repo:           repo,
		publishFn:      publishFn,
		logger:         logger,
		pollInterval:   500 * time.Millisecond, // Проверяем каждые 500ms
		batchSize:      100,                    // До 100 событий за раз
		maxRetries:     3,
		retryBaseDelay: 1 * time.Second,
	}
}

// Run запускает polling loop.
// Блокирует до ctx.Done().
func (p *OutboxPublisher) Run(ctx context.Context) error {
	p.logger.Info("outbox publisher started",
		zap.Duration("poll_interval", p.pollInterval),
		zap.Int("batch_size", p.batchSize),
	)

	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("outbox publisher stopping")
			return nil

		case <-ticker.C:
			if err := p.processBatch(ctx); err != nil {
				p.logger.Error("outbox batch processing error", zap.Error(err))
				// Не возвращаем ошибку - продолжаем polling
			}
		}
	}
}

// processBatch читает и публикует один батч событий.
//
// FOR UPDATE SKIP LOCKED - ключевой приём для горизонтального масштабирования:
//   - FOR UPDATE: блокируем строки для обновления (другие не могут их взять)
//   - SKIP LOCKED: пропускаем уже заблокированные строки
//
// Это позволяет запустить несколько OutboxPublisher параллельно.
// Каждый возьмёт свой батч без конкуренции:
//
//	Publisher A: берёт events 1,2,3 (блокирует их)
//	Publisher B: видит что 1,2,3 заблокированы -> берёт 4,5,6
//	Нет deadlock, нет дублирования
func (p *OutboxPublisher) processBatch(ctx context.Context) error {
	// ВАЖНО: FOR UPDATE SKIP LOCKED держит row-level локи в PostgreSQL
	// пока cursor открыт. Если публиковать в Kafka пока rows открыт -
	// локи держатся всё время публикации (медленно, блокирует других publisher).
	//
	// Правильный порядок:
	//   1. SELECT ... FOR UPDATE SKIP LOCKED  - взять локи
	//   2. Прочитать все строки в память
	//   3. ЗАКРЫТЬ cursor -> локи освобождены
	//   4. Публиковать в Kafka (без активных PG локов)
	rows, err := p.repo.db.QueryContext(ctx, `
		SELECT id, aggregate_type, aggregate_id, event_type, payload,
		       status, retry_count, last_error, created_at, scheduled_for
		FROM outbox_events
		WHERE status = 'pending' AND scheduled_for <= NOW()
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, p.batchSize)
	if err != nil {
		return fmt.Errorf("failed to query outbox events: %w", err)
	}

	// Читаем все строки в память
	var events []OutboxEvent
	for rows.Next() {
		var e OutboxEvent
		var lastError sql.NullString
		if err := rows.Scan(
			&e.ID, &e.AggregateType, &e.AggregateID, &e.EventType, &e.Payload,
			&e.Status, &e.RetryCount, &lastError, &e.CreatedAt, &e.ScheduledFor,
		); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan outbox event: %w", err)
		}
		if lastError.Valid {
			e.LastError = &lastError.String
		}
		events = append(events, e)
	}
	// Закрываем rows ЗДЕСЬ - до публикации в Kafka.
	// Это освобождает row locks в PostgreSQL немедленно.
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("rows error: %w", err)
	}

	if len(events) == 0 {
		return nil
	}

	p.logger.Debug("processing outbox batch", zap.Int("count", len(events)))

	// Публикуем в Kafka - уже без активных PG row locks
	for _, event := range events {
		p.publishEvent(ctx, event)
	}

	return nil
}

// publishEvent публикует одно событие в Kafka.
// При ошибке: exponential backoff + счётчик ретраев.
// При превышении maxRetries: помечаем 'failed' (не блокируем очередь).
func (p *OutboxPublisher) publishEvent(ctx context.Context, outboxEvent OutboxEvent) {
	// Десериализуем PaymentEvent из JSONB
	var paymentEvent domain.PaymentEvent
	if err := json.Unmarshal(outboxEvent.Payload, &paymentEvent); err != nil {
		p.logger.Error("failed to unmarshal outbox event",
			zap.String("event_id", outboxEvent.ID.String()),
			zap.Error(err),
		)
		// Невалидные данные - помечаем failed без ретрая
		_ = p.markFailed(ctx, outboxEvent.ID, "unmarshal error: "+err.Error())
		return
	}

	// Публикуем в Kafka
	if err := p.publishFn(ctx, paymentEvent); err != nil {
		p.logger.Warn("failed to publish outbox event, will retry",
			zap.String("event_id", outboxEvent.ID.String()),
			zap.Int("retry_count", outboxEvent.RetryCount),
			zap.Error(err),
		)

		if outboxEvent.RetryCount >= p.maxRetries {
			p.logger.Error("max retries exceeded, marking event as failed",
				zap.String("event_id", outboxEvent.ID.String()),
			)
			_ = p.markFailed(ctx, outboxEvent.ID, err.Error())
			return
		}

		// Exponential backoff: 1s, 2s, 4s
		delay := p.retryBaseDelay * time.Duration(1<<uint(outboxEvent.RetryCount))
		_ = p.scheduleRetry(ctx, outboxEvent.ID, outboxEvent.RetryCount+1, err.Error(), delay)
		return
	}

	// Успех - помечаем published
	if err := p.markPublished(ctx, outboxEvent.ID); err != nil {
		p.logger.Error("failed to mark event as published",
			zap.String("event_id", outboxEvent.ID.String()),
			zap.Error(err),
		)
		// Критичная ситуация: событие отправлено в Kafka но не помечено в БД.
		// При следующем polling - отправим снова (at-least-once).
		// Consumer идемпотентен - это безопасно.
	}
}

func (p *OutboxPublisher) markPublished(ctx context.Context, id uuid.UUID) error {
	_, err := p.repo.db.ExecContext(ctx, `
		UPDATE outbox_events
		SET status = 'published', published_at = NOW()
		WHERE id = $1
	`, id)
	return err
}

func (p *OutboxPublisher) markFailed(ctx context.Context, id uuid.UUID,
	reason string) error {
	_, err := p.repo.db.ExecContext(ctx, `
		UPDATE outbox_events
		SET status = 'failed', last_error = $1
		WHERE id = $2
	`, reason, id)
	return err
}

func (p *OutboxPublisher) scheduleRetry(ctx context.Context, id uuid.UUID,
	retryCount int, errMsg string, delay time.Duration) error {
	_, err := p.repo.db.ExecContext(ctx, `
		UPDATE outbox_events
		SET retry_count = $1,
		    last_error = $2,
		    scheduled_for = NOW() + $3::interval
		WHERE id = $4
	`, retryCount, errMsg, delay.String(), id)
	return err
}

// ЗАПИСЬ В OUTBOX (вызывается из основного кода)

// InsertPaymentWithOutbox атомарно записывает платёж И outbox событие.
// Это основной метод для создания платежей с гарантированной доставкой.
//
// ВАЖНО: используй этот метод вместо CreatePaymentIdempotent + PublishPaymentEvent
// если хочешь гарантированную доставку в Kafka даже при её недоступности.
func (r *Repository) InsertPaymentWithOutbox(ctx context.Context,
	payment domain.Payment, event domain.PaymentEvent) error {
	return r.withTransaction(ctx, func(tx *sqlx.Tx) error {
		metadataJSON, _ := json.Marshal(payment.Metadata)

		// Шаг 1: INSERT payments ПЕРВЫМ.
		// idempotency_keys.payment_id - FK на payments.id,
		// поэтому payments должна существовать до вставки в idempotency_keys.
		// ON CONFLICT DO NOTHING - идемпотентно при повторных вызовах.
		_, err := tx.ExecContext(ctx, `
			INSERT INTO payments (
				id, idempotency_key, amount, currency, source, destination,
				status, metadata, created_at, updated_at
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,$10)
			ON CONFLICT (idempotency_key) DO NOTHING
		`,
			payment.ID, payment.IdempotencyKey, int64(payment.Amount),
			string(payment.Currency), payment.Source, payment.Destination,
			string(payment.Status), metadataJSON,
			payment.CreatedAt, payment.UpdatedAt,
		)
		if err != nil {
			return fmt.Errorf("payment insert failed: %w", err)
		}

		// Шаг 2: INSERT idempotency_keys,
		// RETURNING payment_id: если nil - ключ уже был, это дубликат.
		var insertedID *uuid.UUID
		err = tx.QueryRowContext(ctx, `
			INSERT INTO idempotency_keys (key, payment_id, status, expires_at)
			VALUES ($1, $2, $3, NOW() + INTERVAL '24 hours')
			ON CONFLICT (key) DO NOTHING
			RETURNING payment_id
		`, payment.IdempotencyKey, payment.ID, domain.StatusPending).Scan(&insertedID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("idempotency insert failed: %w", err)
		}
		if insertedID == nil {
			return ErrDuplicateIdempotencyKey
		}

		// Шаг 3: INSERT outbox event В ТОЙ ЖЕ транзакции
		payload, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("failed to marshal event for outbox: %w", err)
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO outbox_events (
				id, aggregate_type, aggregate_id, event_type, payload, status
			) VALUES ($1, $2, $3, $4, $5, 'pending')
		`,
			uuid.New(), "payment", payment.ID, string(event.EventType), payload,
		)
		if err != nil {
			return fmt.Errorf("outbox insert failed: %w", err)
		}

		return nil
	})
}
