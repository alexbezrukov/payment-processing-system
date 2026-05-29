// Transactional Kafka Producer - второй уровень защиты, самый сложный.
//
// ТЕОРИЯ: Зачем транзакции в Kafka?
//
// Рассмотрим паттерн "read-process-write":
//   Consumer читает из topic A → обрабатывает -> пишет в topic B
//
// Без транзакций возможна такая ситуация:
//   1. Consumer читает payment.created из topic A (offset 100)
//   2. Обрабатывает: списывает деньги
//   3. Пишет payment.completed в topic B
//   4. Пытается закоммитить offset 100 в topic A
//   5. Consumer падает!
//   6. Consumer рестартует, читает offset 100 снова
//   7. Снова списывает деньги - ДВОЙНОЕ СПИСАНИЕ!
//
// С транзакциями:
//   1. BEGIN TRANSACTION
//   2. Consumer читает offset 100
//   3. Пишет payment.completed в topic B (в рамках транзакции)
//   4. Коммитит offset 100 в topic A (в рамках транзакции - это специальная запись)
//   5. COMMIT TRANSACTION
//   6. Если упал на шаге 3-4 - ROLLBACK, оба отменяются атомарно
//   7. Consumer рестартует, читает offset 100 снова (он не был закоммичен)
//   8. Снова обрабатывает - НО ТЕПЕРЬ ИДЕМПОТЕНТНО (idempotency key в PostgreSQL!)
//
// Транзакции Kafka работают между несколькими topic/partition.
// Consumer с isolation.level=read_committed видит только закоммиченные сообщения.
//
// TRANSACTIONAL_ID:
// В отличие от обычного Producer ID (меняется при рестарте),
// TransactionalID - это строка которую мы задаём сами.
// Kafka гарантирует что только один producer с данным TransactionalID активен.
// Если старый producer упал в середине транзакции - новый может её abort.
// Это называется "zombie fencing".

package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"payment-system/internal/domain"
)

// TransactionalProducerConfig - конфигурация для транзакционного producer.
type TransactionalProducerConfig struct {
	Brokers string
	Topic   string

	// TransactionalID - уникальный идентификатор этого producer экземпляра.
	// ВАЖНО: должен быть уникальным среди всех запущенных instances!
	// Типичный паттерн: "processor-{partition}-{hostname}" или "processor-{pod_name}"
	// Если два экземпляра используют один TransactionalID - один станет "zombie"
	// и его транзакции будут автоматически aborted.
	TransactionalID string

	// TransactionTimeoutMs - если транзакция не закрыта за это время,
	// брокер автоматически abort'ит её.
	// Должно быть > max.poll.interval.ms consumer'а.
	TransactionTimeoutMs int
}

// TransactionalProducer - producer с поддержкой Kafka транзакций.
// Использовать когда нужна атомарность produce + commit offset.
type TransactionalProducer struct {
	producer *kafka.Producer
	config   TransactionalProducerConfig
	logger   *zap.Logger
}

// NewTransactionalProducer создаёт транзакционный producer.
//
// КОНФИГУРАЦИЯ:
//
//	"transactional.id" - задаём наш уникальный ID.
//	  Это активирует транзакционный режим.
//	  Kafka зарегистрирует нас как транзакционного producer.
//
//	"transaction.timeout.ms" - таймаут транзакции на стороне брокера.
//	  Если не закрыли транзакцию за это время - брокер abort'ит.
//
//	С transactional.id автоматически включается enable.idempotence=true.
//	Это даёт оба уровня защиты: idempotence + transactions.
func NewTransactionalProducer(cfg TransactionalProducerConfig, logger *zap.Logger) (*TransactionalProducer, error) {
	configMap := kafka.ConfigMap{
		"bootstrap.servers":      cfg.Brokers,
		"transactional.id":       cfg.TransactionalID,
		"transaction.timeout.ms": cfg.TransactionTimeoutMs,
		// enable.idempotence автоматически = true с transactional.id
		"socket.keepalive.enable": true,
		"compression.type":        "snappy",
	}

	p, err := kafka.NewProducer(&configMap)
	if err != nil {
		return nil, fmt.Errorf("failed to create transactional producer: %w", err)
	}

	tp := &TransactionalProducer{
		producer: p,
		config:   cfg,
		logger:   logger,
	}

	// ОБЯЗАТЕЛЬНЫЙ ШАГ: инициализация транзакций.
	// Регистрирует producer у transaction coordinator брокера.
	// Если предыдущий producer с таким TransactionalID упал в середине транзакции,
	// брокер abort'ит старую транзакцию (zombie fencing).
	if err := p.InitTransactions(context.Background()); err != nil {
		p.Close()
		return nil, fmt.Errorf("failed to init transactions: %w", err)
	}

	logger.Info("transactional producer initialized",
		zap.String("transactional_id", cfg.TransactionalID),
		zap.String("brokers", cfg.Brokers),
	)

	return tp, nil
}

// ExecuteTransaction выполняет функцию fn в рамках Kafka транзакции.
//
// Это высокоуровневый API который скрывает сложность управления транзакцией.
// fn получает *TransactionContext для produce сообщений.
//
// Порядок операций:
//  1. BeginTransaction
//  2. Вызываем fn (produce сообщения, получаем offset для коммита)
//  3. CommitTransaction (атомарно коммитит produce + offset)
//  4. Если fn вернул ошибку - AbortTransaction
//
// Почему не просто BeginTransaction/CommitTransaction?
// Потому что нам нужно также закоммитить consumer offset атомарно с produce.
// SendOffsetsToTransaction делает именно это - записывает offset
// как специальное сообщение в транзакции, consumer coordinator
// обновит committed offset только когда транзакция закоммитится.
func (tp *TransactionalProducer) ExecuteTransaction(
	ctx context.Context,
	fn func(txCtx *TransactionContext) error,
) error {
	ctx, span := otel.Tracer("kafka-transactions").Start(ctx, "ExecuteTransaction")
	defer span.End()

	// Шаг 1: Начать транзакцию
	if err := tp.producer.BeginTransaction(); err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	txCtx := &TransactionContext{
		producer: tp.producer,
		topic:    tp.config.Topic,
		logger:   tp.logger,
	}

	// Шаг 2: Выполнить пользовательскую функцию
	if err := fn(txCtx); err != nil {
		span.RecordError(err)
		tp.logger.Warn("transaction function failed, aborting", zap.Error(err))

		// Шаг 3a: Abort при ошибке
		if abortErr := tp.producer.AbortTransaction(ctx); abortErr != nil {
			tp.logger.Error("failed to abort transaction",
				zap.Error(abortErr),
				zap.Error(err),
			)
			// Если abort не удался - нужно пересоздать producer
			// В production здесь бы мы логировали в Sentry и перезапускали сервис
		}
		return fmt.Errorf("transaction aborted: %w", err)
	}

	// Шаг 3b: Commit если всё хорошо
	if err := tp.producer.CommitTransaction(ctx); err != nil {
		span.RecordError(err)
		tp.logger.Error("failed to commit transaction", zap.Error(err))

		// Пробуем abort
		_ = tp.producer.AbortTransaction(ctx)
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	span.SetAttributes(attribute.Bool("transaction.committed", true))
	return nil
}

// Close освобождает ресурсы.
func (tp *TransactionalProducer) Close() {
	tp.producer.Flush(30000)
	tp.producer.Close()
}

// TRANSACTION CONTEXT

// TransactionContext - контекст открытой транзакции.
// Передаётся в fn для produce сообщений и коммита офсетов.
type TransactionContext struct {
	producer *kafka.Producer
	topic    string
	logger   *zap.Logger
}

// ProduceEvent добавляет событие в текущую транзакцию.
// Сообщение не видно consumers пока транзакция не закоммичена!
// Consumer с isolation.level=read_committed будет ждать commit.
func (tc *TransactionContext) ProduceEvent(event domain.PaymentEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &tc.topic,
			Partition: kafka.PartitionAny,
		},
		Key:   []byte(event.Payment.ID.String()),
		Value: payload,
		Headers: []kafka.Header{
			{Key: "event-type", Value: []byte(event.EventType)},
			{Key: "event-id", Value: []byte(event.EventID.String())},
		},
	}

	// Produce в рамках транзакции - не блокирует
	deliveryChan := make(chan kafka.Event, 1)
	if err := tc.producer.Produce(msg, deliveryChan); err != nil {
		return fmt.Errorf("failed to produce in transaction: %w", err)
	}

	// Ждём подтверждения
	e := <-deliveryChan
	m := e.(*kafka.Message)
	if m.TopicPartition.Error != nil {
		return fmt.Errorf("transactional produce failed: %w", m.TopicPartition.Error)
	}

	tc.logger.Debug("produced in transaction",
		zap.String("payment_id", event.Payment.ID.String()),
		zap.Int32("partition", m.TopicPartition.Partition),
		zap.Int64("offset", int64(m.TopicPartition.Offset)),
	)

	return nil
}

// CommitConsumerOffsets атомарно коммитит consumer offsets как часть транзакции.
// Это КЛЮЧЕВАЯ операция для exactly-once read-process-write!
//
// Вместо обычного consumer.CommitOffsets() мы используем
// SendOffsetsToTransaction() который записывает offset в транзакционный лог.
// Consumer coordinator обновит committed offset только после CommitTransaction.
//
// offsets - map от TopicPartition к следующему offset для чтения (текущий + 1)
// consumerGroupID - group.id нашего consumer
func (tc *TransactionContext) CommitConsumerOffsets(
	ctx context.Context,
	offsets []kafka.TopicPartition,
	consumerGroupMetadata *kafka.ConsumerGroupMetadata,
) error {
	if err := tc.producer.SendOffsetsToTransaction(ctx, offsets, consumerGroupMetadata); err != nil {
		return fmt.Errorf("failed to send offsets to transaction: %w", err)
	}
	return nil
}
