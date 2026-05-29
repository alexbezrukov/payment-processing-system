// PostgreSQL Repository с идемпотентной записью платежей.
//
// ТЕОРИЯ: Idempotency Keys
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
// Иначе: записали платёж, но не записали ключ -> при ретрае дубликат.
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
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"payment-system/internal/domain"
)

// ErrDuplicateIdempotencyKey платёж с таким ключом уже существует.
var ErrDuplicateIdempotencyKey = errors.New("payment with this idempotency key already exists")

// ErrPaymentNotFound платёж не найден.
var ErrPaymentNotFound = errors.New("payment not found")

// ErrOffsetAlreadyProcessed этот Kafka offset уже обработан.
var ErrOffsetAlreadyProcessed = errors.New("kafka offset already processed")

// Repository - PostgreSQL репозиторий для платежей.
// Все операции идемпотентны.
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

	// Настройки connection pool.
	// В production настраивай под нагрузку.
	//
	// MaxOpenConns - максимальное количество открытых соединений.
	//   Каждое соединение = ~5MB RAM в PostgreSQL.
	//   Типично: 10-25 для небольших сервисов.
	//   Больше не значит быстрее - PostgreSQL имеет свои ограничения.
	db.SetMaxOpenConns(25)

	// MaxIdleConns - соединения которые остаются открытыми при отсутствии нагрузки.
	//   Должно быть <= MaxOpenConns.
	//   Меньше = меньше памяти, но дольше установка новых соединений.
	db.SetMaxIdleConns(10)

	// ConnMaxLifetime - максимальное время жизни соединения.
	//   После этого соединение закрывается и открывается новое.
	//   Нужно для работы с load balancer'ами и обновлением SSL сертификатов.
	db.SetConnMaxLifetime(5 * time.Minute)

	// ConnMaxIdleTime - максимальное время простоя соединения.
	db.SetConnMaxIdleTime(1 * time.Minute)

	return &Repository{db: db, logger: logger}, nil
}

// СОЗДАНИЕ ПЛАТЕЖА

// CreatePaymentIdempotent создаёт платёж с проверкой idempotency key.
//
// Атомарная операция:
//  1. Проверяем есть ли уже такой idempotency_key
//  2. Если есть - возвращаем ErrDuplicateIdempotencyKey
//  3. Если нет - INSERT платежа И idempotency_key в одной транзакции
//
// Используем PostgreSQL транзакцию для атомарности.
// Любой сбой между шагами = автоматический rollback.
//
// ПОЧЕМУ ON CONFLICT DO NOTHING А НЕ SELECT + INSERT?
//
// Anti-pattern (race condition!):
//  1. Проверяем: SELECT * FROM idempotency_keys WHERE key = $1
//  2. Не нашли -> делаем INSERT платежа
//  3. Между шагами 1 и 2 другой запрос вставил тот же ключ
//  4. INSERT платежа проходит дважды -> дублирование!
//
// Correct pattern (атомарный):
//
//	INSERT INTO idempotency_keys ... ON CONFLICT (key) DO NOTHING RETURNING *
//	Если RETURNING не вернул строку - конфликт, дубликат.
// func (r *Repository) CreatePaymentIdempotent(ctx context.Context, payment domain.Payment) error {
// 	ctx, span := otel.Tracer("postgres").Start(ctx, "CreatePaymentIdempotent")
// 	defer span.End()

// 	span.SetAttributes(
// 		attribute.String("payment.id", payment.ID.String()),
// 		attribute.String("idempotency.key", payment.IdempotencyKey),
// 	)

// 	// Сериализуем metadata для JSONB поля
// 	metadataJSON, err := json.Marshal(payment.Metadata)
// 	if err != nil {
// 		metadataJSON = []byte("{}")
// 	}

// 	// Используем транзакцию для атомарности INSERT в обе таблицы
// 	return r.withTransaction(ctx, func(tx *sqlx.Tx) error {

// 		// Шаг 1: Атомарная вставка idempotency key.
// 		// ON CONFLICT DO NOTHING - если ключ уже есть, не делаем ничего.
// 		// RETURNING id - если строка вставлена, вернёт ID. Если конфликт - не вернёт ничего.
// 		var existingID *uuid.UUID
// 		err := tx.QueryRowContext(ctx, `
// 			INSERT INTO idempotency_keys (key, payment_id, status, response, expires_at)
// 			VALUES ($1, $2, $3, $4, NOW() + INTERVAL '24 hours')
// 			ON CONFLICT (key) DO NOTHING
// 			RETURNING payment_id
// 		`, payment.IdempotencyKey, payment.ID, domain.StatusPending, nil).Scan(&existingID)

// 		if err != nil && !errors.Is(err, sql.ErrNoRows) {
// 			return fmt.Errorf("failed to insert idempotency key: %w", err)
// 		}

// 		// Если строка не вставлена - конфликт, ключ уже существует
// 		if existingID == nil {
// 			span.SetAttributes(attribute.Bool("duplicate", true))
// 			return ErrDuplicateIdempotencyKey
// 		}

// 		// Шаг 2: Вставка платежа
// 		_, err = tx.ExecContext(ctx, `
// 			INSERT INTO payments (
// 				id, idempotency_key, amount, currency, source, destination,
// 				status, metadata, kafka_topic, kafka_partition, kafka_offset,
// 				created_at, updated_at
// 			) VALUES (
// 				$1, $2, $3, $4, $5, $6,
// 				$7, $8::jsonb, $9, $10, $11,
// 				$12, $13
// 			)
// 		`,
// 			payment.ID,
// 			payment.IdempotencyKey,
// 			int64(payment.Amount),
// 			string(payment.Currency),
// 			payment.Source,
// 			payment.Destination,
// 			string(payment.Status),
// 			metadataJSON,
// 			payment.KafkaTopic,
// 			payment.KafkaPartition,
// 			payment.KafkaOffset,
// 			payment.CreatedAt,
// 			payment.UpdatedAt,
// 		)
// 		if err != nil {
// 			return fmt.Errorf("failed to insert payment: %w", err)
// 		}

// 		return nil
// 	})
// }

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
// Для высокочастотных обновлений предпочтительна оптимистичная.
func (r *Repository) UpdatePaymentStatus(
	ctx context.Context,
	paymentID uuid.UUID,
	fromStatus, toStatus domain.PaymentStatus,
	errorMessage *string,
) error {
	ctx, span := otel.Tracer("postgres").Start(ctx, "UpdatePaymentStatus")
	defer span.End()

	now := time.Now().UTC()

	result, err := r.db.ExecContext(ctx, `
		UPDATE payments
		SET
			status = $1,
			error_message = $2,
			processed_at = CASE
				WHEN $3 IN ('completed', 'failed')
				THEN $4
				ELSE processed_at
			END,
			updated_at = $4
		WHERE id = $5
		  AND status = $6
	`, toStatus,
		errorMessage,
		toStatus,
		now,
		paymentID,
		fromStatus)

	if err != nil {
		return fmt.Errorf("failed to update payment status: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		// Два варианта:
		// 1. Платёж не найден
		// 2. Статус уже изменился (concurrent update)
		// Разбираемся - ищем платёж
		var currentStatus domain.PaymentStatus
		err := r.db.QueryRowContext(ctx,
			"SELECT status FROM payments WHERE id = $1", paymentID,
		).Scan(&currentStatus)

		if errors.Is(err, sql.ErrNoRows) {
			return ErrPaymentNotFound
		}
		if err != nil {
			return fmt.Errorf("failed to check payment: %w", err)
		}

		// Платёж найден но статус другой
		r.logger.Warn("payment status conflict",
			zap.String("payment_id", paymentID.String()),
			zap.String("expected", string(fromStatus)),
			zap.String("actual", string(currentStatus)),
			zap.String("target", string(toStatus)),
		)
		// Если статус уже тот что нам нужен - всё ок (идемпотентно)
		if currentStatus == toStatus {
			return nil
		}
		return fmt.Errorf("payment status is %s, expected %s", currentStatus, fromStatus)
	}

	// Обновляем idempotency key с финальным статусом
	_, err = r.db.ExecContext(ctx, `
		UPDATE idempotency_keys
		SET status = $1
		WHERE payment_id = $2
	`, toStatus, paymentID)
	if err != nil {
		r.logger.Warn("failed to update idempotency key status",
			zap.Error(err),
			zap.String("payment_id", paymentID.String()),
		)
		// Не возвращаем ошибку - это некритично
	}

	return nil
}

// RecordProcessedOffset записывает обработанный Kafka offset В ТОЙ ЖЕ транзакции
// что и платёж. Это КЛЮЧ к exactly-once в PostgreSQL стороне.
//
// Проблема без этого:
//  1. Обрабатываем сообщение -> INSERT payment
//  2. Kafka consumer падает до коммита offset
//  3. Kafka снова присылает это сообщение
//  4. Идемпотентность по idempotency_key защищает - хорошо
//     НО: если сообщение не имеет idempotency_key (внутренние события) - дублирование!
//
// Решение: записываем partition+offset вместе с платежом.
// При рестарте - проверяем не обрабатывали ли мы уже этот offset.
//
// Это называется "storing offsets in the same database as the data" -
// классический паттерн для exactly-once без Kafka транзакций.
func (r *Repository) ProcessPaymentWithOffset(
	ctx context.Context,
	payment domain.Payment,
) error {
	ctx, span := otel.Tracer("postgres").Start(ctx, "ProcessPaymentWithOffset")
	defer span.End()

	return r.withTransaction(ctx, func(tx *sqlx.Tx) error {

		// Шаг 1: Проверяем не обрабатывали ли уже этот offset
		var exists bool
		err := tx.QueryRowContext(ctx, `
			SELECT EXISTS(
				SELECT 1 FROM processed_kafka_offsets
				WHERE topic = $1 AND partition = $2 AND offset_value = $3
			)
		`, payment.KafkaTopic, payment.KafkaPartition, payment.KafkaOffset).Scan(&exists)

		if err != nil {
			return fmt.Errorf("failed to check processed offset: %w", err)
		}

		if exists {
			span.SetAttributes(attribute.Bool("already_processed", true))
			r.logger.Info("offset already processed, skipping",
				zap.String("topic", payment.KafkaTopic),
				zap.Int32("partition", payment.KafkaPartition),
				zap.Int64("offset", payment.KafkaOffset),
			)
			return nil // Идемпотентно - просто пропускаем
		}

		// Шаг 2: INSERT платёж с idempotency check
		metadataJSON, _ := json.Marshal(payment.Metadata)

		r.logger.Info("before insert",
			zap.String("topic", payment.KafkaTopic),
			zap.Int32("partition", payment.KafkaPartition),
			zap.Int64("offset", payment.KafkaOffset),
		)

		_, err = tx.ExecContext(ctx, `
			INSERT INTO payments (
				id,
				idempotency_key,
				amount,
				currency,
				source,
				destination,
				status,
				metadata,
				kafka_topic,
				kafka_partition,
				kafka_offset,
				created_at,
				updated_at
			)
			VALUES (
							$1, $2, $3, $4, $5, $6,
							$7, $8::jsonb, $9, $10,
							$11, $12, $13
			)
			ON CONFLICT (idempotency_key)
			DO UPDATE SET
							kafka_topic = COALESCE(payments.kafka_topic, EXCLUDED.kafka_topic),
							kafka_partition = COALESCE(payments.kafka_partition, EXCLUDED.kafka_partition),
							kafka_offset = COALESCE(payments.kafka_offset, EXCLUDED.kafka_offset),
							updated_at = NOW()
		`,
			payment.ID, payment.IdempotencyKey,
			int64(payment.Amount), string(payment.Currency),
			payment.Source, payment.Destination,
			string(payment.Status), metadataJSON,
			payment.KafkaTopic, payment.KafkaPartition, payment.KafkaOffset,
			payment.CreatedAt, payment.UpdatedAt,
		)
		if err != nil {
			return fmt.Errorf("failed to upsert payment: %w", err)
		}

		// Шаг 3: Записываем обработанный offset В ТОЙ ЖЕ транзакции.
		// Если транзакция откатится - offset тоже не запишется.
		// Это гарантирует что "offset обработан" и "платёж записан" атомарно.
		_, err = tx.ExecContext(ctx, `
			INSERT INTO processed_kafka_offsets (topic, partition, offset_value, processed_at)
			VALUES ($1, $2, $3, NOW())
			ON CONFLICT (topic, partition) DO UPDATE
				SET offset_value = EXCLUDED.offset_value,
					processed_at = EXCLUDED.processed_at
		`, payment.KafkaTopic, payment.KafkaPartition, payment.KafkaOffset)
		if err != nil {
			return fmt.Errorf("failed to record processed offset: %w", err)
		}

		return nil
	})
}

// GetLastProcessedOffset возвращает последний обработанный offset для partition.
// Используется при старте consumer для восстановления позиции.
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

// IDEMPOTENCY CACHE

// GetIdempotencyRecord возвращает закешированный ответ для idempotency key.
// Nil означает что ключ не найден (новый запрос).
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

// UpdateIdempotencyResponse обновляет закешированный ответ после обработки.
// Записываем финальный HTTP ответ чтобы вернуть при ретрае.
func (r *Repository) UpdateIdempotencyResponse(ctx context.Context, key string, status domain.PaymentStatus, response []byte) error {
	_, err := r.db.ExecContext(ctx, `
		UPDATE idempotency_keys
		SET status = $1, response = $2
		WHERE key = $3
	`, status, response, key)
	return err
}

// ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ

// DB возвращает raw *sqlx.DB - используется в тестах.
func (r *Repository) DB() *sqlx.DB {
	return r.db
}

// withTransaction выполняет функцию в PostgreSQL транзакции.
// Автоматически rollback при ошибке, commit при успехе.
func (r *Repository) withTransaction(ctx context.Context, fn func(tx *sqlx.Tx) error) error {
	tx, err := r.db.BeginTxx(ctx, &sql.TxOptions{
		// Isolation level для exactly-once:
		// READ COMMITTED - стандартный уровень, безопасен с нашими ON CONFLICT.
		// Если нужно предотвратить phantom reads - использовать REPEATABLE READ.
		// SERIALIZABLE - максимальные гарантии но наибольшие накладные расходы.
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p) // Перебрасываем panic после rollback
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
			status, metadata, kafka_topic, kafka_partition, kafka_offset,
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

	_ = json.Unmarshal(metadataJSON, &p.Metadata)

	return &p, nil
}
