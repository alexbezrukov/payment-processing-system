// PostgreSQL Repository с идемпотентной записью платежей.
//
// ТЕОРИЯ: КЛЮЧИ ИДЕМПОТЕНТНОСТИ
//
// Idempotency key - это уникальный ключ который клиент генерирует
// один раз и повторяет при каждом ретрае.
//
// Алгоритм:
//   1. Клиент генерирует UUID v4 = "550e8400-e29b-41d4-a716-446655440000"
//   2. Делает POST /payments с заголовком Idempotency-Key: <UUID>
//   3. Если ответ потерялся - повторяет с ТЕМ ЖЕ ключом
//   4. Сервер проверяет: ключ уже есть в БД?
//      - Да: возвращает закешированный ответ (не обрабатывает снова)
//      - Нет: обрабатывает, записывает ключ + ответ атомарно
//
// КРИТИЧЕСКИ ВАЖНО: запись idempotency key и платежа должна быть
// АТОМАРНОЙ (в одной PostgreSQL транзакции).
// Уникальный ключ в payments запрещает второй платёж, а общая транзакция
// дополнительно гарантирует, что исходный ответ и событие outbox тоже сохранены.
//
// СХЕМА ТАБЛИЦ:
//   payments - основные данные платежей
//   idempotency_keys - ключи дедупликации с кешированными ответами
//   processed_kafka_offsets - какие Kafka offsets уже обработаны
//   outbox_events - события для Outbox Pattern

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
	_ "github.com/lib/pq"
	"go.uber.org/zap"

	"payment-system/internal/domain"
)

// ErrDuplicateIdempotencyKey платёж с таким ключом уже существует.
var ErrDuplicateIdempotencyKey = errors.New("payment with this idempotency key already exists")

// ErrPaymentNotFound платёж не найден.
var ErrPaymentNotFound = errors.New("payment not found")

// Repository - PostgreSQL репозиторий для платежей.
// Уникальные ключи, явные переходы статусов и совместная запись результата с offset защищают от повторов.
type Repository struct {
	db     *sqlx.DB
	logger *zap.Logger
}

// NewRepository создаёт Repository.
// dsn формат: "postgres://user:password@host:5432/dbname?sslmode=disable"
func NewRepository(dsn string, logger *zap.Logger) (*Repository, error) {
	db, err := sqlx.Connect("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}

	// Настройки пула соединений.
	// В рабочей среде настраивай под нагрузку.
	//
	// MaxOpenConns - максимальное количество открытых соединений.
	//   Соединения потребляют память PostgreSQL; расход зависит от выполняемых запросов.
	//   Типично: 10-25 для небольших сервисов.
	//   Больше не значит быстрее - PostgreSQL имеет свои ограничения.
	db.SetMaxOpenConns(25)

	// MaxIdleConns - соединения которые остаются открытыми при отсутствии нагрузки.
	//   Должно быть <= MaxOpenConns.
	//   Меньше = меньше памяти, но дольше установка новых соединений.
	db.SetMaxIdleConns(10)

	// ConnMaxLifetime - максимальное время жизни соединения.
	//   После этого соединение закрывается и открывается новое.
	//   Нужно для работы с балансировщиками нагрузки и обновления сертификатов SSL.
	db.SetConnMaxLifetime(5 * time.Minute)

	// ConnMaxIdleTime - максимальное время простоя соединения.
	db.SetConnMaxIdleTime(1 * time.Minute)

	return &Repository{db: db, logger: logger}, nil
}

// ОБНОВЛЕНИЕ СТАТУСА

// UpdatePaymentStatus обновляет статус платежа.
// Использует оптимистичную конкуренцию (CAS - Compare And Swap).
//
// Оптимистичная конкуренция:
//
//	UPDATE payments SET status = $new
//	WHERE id = $id AND status = $expected
//
// Если status изменился между нашим SELECT и UPDATE - UPDATE ничего не обновит
// (rows_affected = 0). Мы узнаём о конфликте и можем среагировать.
//
// Альтернатива: пессимистичная блокировка (SELECT FOR UPDATE).
// Блокирует строку до конца транзакции - безопасно но медленнее.
// Выбор блокировки зависит от операции и ожидаемой конкуренции.
func (r *Repository) UpdatePaymentStatus(
	ctx context.Context,
	paymentID uuid.UUID,
	fromStatus, toStatus domain.PaymentStatus,
	errorMessage *string,
) error {
	if !((fromStatus == domain.StatusPending && toStatus == domain.StatusProcessing) ||
		(fromStatus == domain.StatusProcessing && (toStatus == domain.StatusCompleted || toStatus == domain.StatusFailed))) {
		return errors.New("invalid payment status transition")
	}
	return r.withTransaction(ctx, func(tx *sqlx.Tx) error {
		result, err := tx.ExecContext(ctx, `
			UPDATE payments
			SET status = $1, error_message = $2,
				processed_at = CASE WHEN $1 IN ('completed', 'failed') THEN NOW() ELSE processed_at END
			WHERE id = $3 AND status = $4
		`, toStatus, errorMessage, paymentID, fromStatus)
		if err != nil {
			return fmt.Errorf("update payment status: %w", err)
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count == 0 {
			return fmt.Errorf("payment %s is missing or is no longer %s", paymentID, fromStatus)
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE idempotency_keys SET status = $1 WHERE payment_id = $2
		`, toStatus, paymentID)
		return err
	})
}

// ProcessPaymentWithOffset сохраняет окончательный результат платежа и его Kafka offset
// в одной транзакции. Начало вызова шлюза ещё не означает, что сообщение обработано.
// Обработка сообщений одной партиции должна завершаться в порядке их offsets.
func (r *Repository) ProcessPaymentWithOffset(ctx context.Context, payment domain.Payment) error {
	if payment.Status != domain.StatusCompleted && payment.Status != domain.StatusFailed {
		return errors.New("only a final payment result can advance the processed offset")
	}
	if payment.KafkaTopic == "" || payment.KafkaPartition < 0 || payment.KafkaOffset < 0 {
		return errors.New("invalid Kafka position")
	}

	return r.withTransaction(ctx, func(tx *sqlx.Tx) error {
		// Создаём строку для блокировки, даже если это первое сообщение в партиции.
		_, err := tx.ExecContext(ctx, `
			INSERT INTO processed_kafka_offsets (topic, partition, offset_value)
			VALUES ($1, $2, -1)
			ON CONFLICT (topic, partition) DO NOTHING
		`, payment.KafkaTopic, payment.KafkaPartition)
		if err != nil {
			return fmt.Errorf("initialize offset: %w", err)
		}

		var lastOffset int64
		err = tx.QueryRowContext(ctx, `
			SELECT offset_value FROM processed_kafka_offsets
			WHERE topic = $1 AND partition = $2
			FOR UPDATE
		`, payment.KafkaTopic, payment.KafkaPartition).Scan(&lastOffset)
		if err != nil {
			return fmt.Errorf("lock offset: %w", err)
		}
		var currentStatus domain.PaymentStatus
		err = tx.QueryRowContext(ctx, `
			SELECT status FROM payments WHERE id = $1 AND idempotency_key = $2
			FOR UPDATE
		`, payment.ID, payment.IdempotencyKey).Scan(&currentStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrPaymentNotFound
		}
		if err != nil {
			return fmt.Errorf("lock payment: %w", err)
		}

		switch currentStatus {
		case domain.StatusProcessing:
			_, err = tx.ExecContext(ctx, `
				UPDATE payments
				SET status = $1, error_message = $2, processed_at = NOW(),
					kafka_topic = $3, kafka_partition = $4, kafka_offset = $5
				WHERE id = $6
			`, payment.Status, payment.ErrorMessage, payment.KafkaTopic,
				payment.KafkaPartition, payment.KafkaOffset, payment.ID)
			if err != nil {
				return fmt.Errorf("save final payment result: %w", err)
			}
		case domain.StatusCompleted, domain.StatusFailed:
			// Повторная публикация из outbox может иметь новый offset. Сохраняем прежний результат платежа.
			if currentStatus != payment.Status {
				return fmt.Errorf("payment is already %s", currentStatus)
			}
			if payment.KafkaOffset <= lastOffset {
				return nil
			}
		default:
			return fmt.Errorf("cannot finish payment in state %s", currentStatus)
		}

		_, err = tx.ExecContext(ctx, `
			UPDATE idempotency_keys SET status = $1 WHERE payment_id = $2
		`, payment.Status, payment.ID)
		if err != nil {
			return fmt.Errorf("save idempotency status: %w", err)
		}

		_, err = tx.ExecContext(ctx, `
			UPDATE processed_kafka_offsets
			SET offset_value = $3, processed_at = NOW()
			WHERE topic = $1 AND partition = $2 AND offset_value < $3
		`, payment.KafkaTopic, payment.KafkaPartition, payment.KafkaOffset)
		return err
	})
}

// GetLastProcessedOffset возвращает последний обработанный offset для partition.
// Метод доступен для диагностики; сам consumer после перезапуска использует подтверждённую позицию Kafka.
func (r *Repository) GetLastProcessedOffset(ctx context.Context, topic string, partition int32) (int64, error) {
	var offset int64
	err := r.db.QueryRowContext(ctx, `
		SELECT offset_value FROM processed_kafka_offsets
		WHERE topic = $1 AND partition = $2
	`, topic, partition).Scan(&offset)

	if errors.Is(err, sql.ErrNoRows) {
		return -1, nil // Нет записей - начинаем с начала
	}
	return offset, err
}

// КЕШ ИДЕМПОТЕНТНЫХ ОТВЕТОВ

// GetIdempotencyRecord возвращает закешированный ответ для idempotency key.
// nil означает, что кеш отсутствует или истёк; ключ при этом может оставаться занятым в payments.
func (r *Repository) GetIdempotencyRecord(ctx context.Context, key string) (*domain.IdempotencyRecord, error) {
	var record domain.IdempotencyRecord
	err := r.db.QueryRowContext(ctx, `
		SELECT key, payment_id, status, response, created_at, expires_at
		FROM idempotency_keys
		WHERE key = $1 AND expires_at > NOW()
	`, key).Scan(
		&record.Key, &record.PaymentID, &record.Status,
		&record.Response, &record.CreatedAt, &record.ExpiresAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get idempotency record: %w", err)
	}

	return &record, nil
}

// ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ

// DB возвращает прямой доступ к *sqlx.DB; используется для настройки пула и в тестах.
func (r *Repository) DB() *sqlx.DB {
	return r.db
}

// withTransaction выполняет функцию в PostgreSQL транзакции.
// При ошибке откатывает транзакцию, при успехе фиксирует её.
func (r *Repository) withTransaction(ctx context.Context, fn func(tx *sqlx.Tx) error) error {
	tx, err := r.db.BeginTxx(ctx, &sql.TxOptions{
		// Уровень изоляции транзакции:
		// READ COMMITTED достаточно вместе с уникальными ограничениями и явными блокировками строк.
		// В PostgreSQL REPEATABLE READ дополнительно предотвращает фантомные чтения.
		// SERIALIZABLE - максимальные гарантии но наибольшие накладные расходы.
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p) // Повторно вызываем panic после отката транзакции.
		}
	}()

	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(); rbErr != nil {
			r.logger.Error("rollback failed", zap.Error(rbErr), zap.Error(err))
		}
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// GetPayment возвращает платёж по ID.
func (r *Repository) GetPayment(ctx context.Context, id uuid.UUID) (*domain.Payment, error) {
	var p domain.Payment
	var metadataJSON []byte
	var errorMsg sql.NullString

	err := r.db.QueryRowContext(ctx, `
		SELECT id, idempotency_key, amount, currency, source, destination,
			status, metadata, COALESCE(kafka_topic, ''),
			COALESCE(kafka_partition, 0), COALESCE(kafka_offset, 0),
			error_message, created_at, updated_at, processed_at
		FROM payments WHERE id = $1
	`, id).Scan(
		&p.ID, &p.IdempotencyKey, &p.Amount, &p.Currency,
		&p.Source, &p.Destination, &p.Status, &metadataJSON,
		&p.KafkaTopic, &p.KafkaPartition, &p.KafkaOffset,
		&errorMsg, &p.CreatedAt, &p.UpdatedAt, &p.ProcessedAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrPaymentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get payment: %w", err)
	}

	if errorMsg.Valid {
		p.ErrorMessage = &errorMsg.String
	}

	if err := json.Unmarshal(metadataJSON, &p.Metadata); err != nil {
		return nil, fmt.Errorf("decode payment metadata: %w", err)
	}

	return &p, nil
}

// GetPaymentByIdempotencyKey ищет платёж по постоянному уникальному ключу в payments.
// Истечение кеша ответа не разрешает повторно использовать ключ для нового платежа.
func (r *Repository) GetPaymentByIdempotencyKey(ctx context.Context, key string) (*domain.Payment, error) {
	var id uuid.UUID
	err := r.db.QueryRowContext(ctx, "SELECT id FROM payments WHERE idempotency_key = $1", key).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrPaymentNotFound
	}
	if err != nil {
		return nil, err
	}
	return r.GetPayment(ctx, id)
}
