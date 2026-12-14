// Outbox Pattern - надёжная доставка событий из PostgreSQL в Kafka.
//
// ПРОБЛЕМА:
// Без outbox API мог бы выполнить такие отдельные действия:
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
// ПЕРИОДИЧЕСКИЙ ОПРОС И CDC:
//   Периодический опрос в этом файле: SELECT с заданным интервалом.
//   CDC через Debezium читает WAL PostgreSQL и не требует периодических SELECT.
//   Выбор зависит от нагрузки, допустимой задержки и возможностей сопровождения.

package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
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
	retryBaseDelay time.Duration // Базовая задержка для exponential backoff
}

// NewOutboxPublisher создаёт OutboxPublisher.
func NewOutboxPublisher(repo *Repository, publishFn PublishFn,
	logger *zap.Logger, pollInterval time.Duration, batchSize int) *OutboxPublisher {
	return &OutboxPublisher{
		repo:           repo,
		publishFn:      publishFn,
		logger:         logger,
		pollInterval:   pollInterval,
		batchSize:      batchSize,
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

// processBatch удерживает блокировку строки до публикации события и фиксации
// изменений в БД. Закрытие курсора не освобождает блокировки явной транзакции.
// Обработка одного события на транзакцию ограничивает время блокировки и упрощает пример.
func (p *OutboxPublisher) processBatch(ctx context.Context) error {
	for i := 0; i < p.batchSize; i++ {
		found := false
		err := p.repo.withTransaction(ctx, func(tx *sqlx.Tx) error {
			var event OutboxEvent
			err := tx.QueryRowContext(ctx, `
				SELECT id, payload, retry_count FROM outbox_events
				WHERE status = 'pending' AND scheduled_for <= NOW()
				ORDER BY created_at, id
				LIMIT 1 FOR UPDATE SKIP LOCKED
			`).Scan(&event.ID, &event.Payload, &event.RetryCount)
			if err == sql.ErrNoRows {
				return nil
			}
			if err != nil {
				return fmt.Errorf("select outbox event: %w", err)
			}
			found = true
			return p.publishEvent(ctx, tx, event)
		})
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
	}
	return nil
}

func (p *OutboxPublisher) publishEvent(ctx context.Context, tx *sqlx.Tx, event OutboxEvent) error {
	var paymentEvent domain.PaymentEvent
	if err := json.Unmarshal(event.Payload, &paymentEvent); err != nil {
		p.logger.Error("invalid outbox payload, operator action required", zap.Error(err))
		_, updateErr := tx.ExecContext(ctx, `
			UPDATE outbox_events SET status = 'failed', last_error = $1 WHERE id = $2
		`, err.Error(), event.ID)
		return updateErr
	}

	publishCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := p.publishFn(publishCtx, paymentEvent); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Недоступность Kafka не должна навсегда остановить обработку корректного платежа.
		// Продолжаем повторы без ограничения количества, но задержка не превышает 64 секунд.
		delay := p.retryBaseDelay * time.Duration(1<<uint(min(event.RetryCount, 6)))
		p.logger.Warn("outbox publication failed, retry scheduled",
			zap.String("event_id", event.ID.String()), zap.Error(err))
		_, updateErr := tx.ExecContext(ctx, `
			UPDATE outbox_events
			SET retry_count = retry_count + 1, last_error = $1,
				scheduled_for = NOW() + $2 * INTERVAL '1 second'
			WHERE id = $3
		`, err.Error(), delay.Seconds(), event.ID)
		return updateErr
	}

	_, err := tx.ExecContext(ctx, `
		UPDATE outbox_events SET status = 'published', published_at = NOW(), last_error = NULL
		WHERE id = $1
	`, event.ID)
	return err
}

// ЗАПИСЬ В OUTBOX (вызывается из основного кода)

// InsertPaymentWithOutbox атомарно записывает платёж И outbox событие.
// Это основной метод для создания платежей с гарантированной доставкой.
//
// Нельзя заменять эту транзакцию отдельной записью в БД и отправкой в Kafka.
func (r *Repository) InsertPaymentWithOutbox(ctx context.Context,
	payment domain.Payment, event domain.PaymentEvent) error {
	return r.withTransaction(ctx, func(tx *sqlx.Tx) error {
		metadata := payment.Metadata
		if metadata == nil {
			metadata = map[string]string{}
		}
		metadataJSON, err := json.Marshal(metadata)
		if err != nil {
			return err
		}

		// Шаг 1: INSERT payments ПЕРВЫМ.
		// idempotency_keys.payment_id - FK на payments.id,
		// поэтому payments должна существовать до вставки в idempotency_keys.
		// ON CONFLICT DO NOTHING - идемпотентно при повторных вызовах.
		result, err := tx.ExecContext(ctx, `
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

		inserted, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if inserted == 0 {
			return ErrDuplicateIdempotencyKey
		}

		// Сохраняем полный исходный ответ до фиксации транзакции платежа.
		response, err := json.Marshal(domain.NewPaymentResponse(payment))
		if err != nil {
			return err
		}

		_, err = tx.ExecContext(ctx, `
			INSERT INTO idempotency_keys (key, payment_id, status, response, expires_at)
			VALUES ($1, $2, $3, $4::jsonb, NOW() + INTERVAL '24 hours')
		`, payment.IdempotencyKey, payment.ID, domain.StatusPending, response)
		if err != nil {
			return fmt.Errorf("idempotency insert failed: %w", err)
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
