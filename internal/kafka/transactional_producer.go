// Транзакционный отправитель Kafka — пример атомарной публикации сообщений и подтверждения offsets.
//
// Это отдельный пример цепочки «чтение — обработка — запись» внутри Kafka. API
// и обработчик платежей этот producer не создают. Транзакции Kafka атомарно
// публикуют выходные сообщения и подтверждают входные offsets, но не включают PostgreSQL
// или внешний шлюз. Внутри fn нельзя выполнять списание без отдельной защиты от повторов.
// Параметр transactional.id должен сохраняться у логического обработчика после перезапуска
// и различаться у одновременно работающих обработчиков: новая копия блокирует устаревшую.

package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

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
	// а его незавершённая транзакция будет отменена.
	TransactionalID string

	// TransactionTimeoutMs - если транзакция не закрыта за это время,
	// брокер автоматически отменяет её.
	// Таймаут должен покрывать работу транзакции, укладываться в лимит брокера и не мешать своевременному Poll.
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
//	  Если не закрыли транзакцию за это время - брокер отменяет транзакцию.
//
//	С transactional.id автоматически включается enable.idempotence=true.
//	Это даёт оба уровня защиты: idempotence + transactions.
func NewTransactionalProducer(cfg TransactionalProducerConfig, logger *zap.Logger) (*TransactionalProducer, error) {
	configMap := kafka.ConfigMap{
		"bootstrap.servers":      cfg.Brokers,
		"transactional.id":       cfg.TransactionalID,
		"enable.idempotence":     true,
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
	// брокер отменяет старую транзакцию и блокирует устаревший экземпляр (zombie fencing).
	initCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.InitTransactions(initCtx); err != nil {
		p.Close()
		return nil, fmt.Errorf("failed to init transactions: %w", err)
	}

	go func() {
		for event := range p.Events() {
			if err, ok := event.(kafka.Error); ok {
				logger.Error("transactional producer error", zap.Error(err))
			}
		}
	}()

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
//  1. Начинаем транзакцию вызовом BeginTransaction.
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

	if err := tp.producer.BeginTransaction(); err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			// Откат должен выполняться даже после истечения контекста вызывающего кода.
			abortCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := tp.producer.AbortTransaction(abortCtx); err != nil {
				tp.logger.Error("abort failed; recreate transactional producer", zap.Error(err))
			}
		}
	}()

	txCtx := &TransactionContext{
		producer: tp.producer, topic: tp.config.Topic, logger: tp.logger, ctx: ctx,
	}
	if err := fn(txCtx); err != nil {
		return fmt.Errorf("transaction work failed: %w", err)
	}
	for {
		err := tp.producer.CommitTransaction(ctx)
		if err == nil {
			committed = true
			span.SetAttributes(attribute.Bool("transaction.committed", true))
			return nil
		}
		kerr, ok := err.(kafka.Error)
		if !ok || !kerr.IsRetriable() || kerr.TxnRequiresAbort() {
			return fmt.Errorf("commit transaction: %w", err)
		}
		// Повторяем COMMIT той же транзакции, не вызывая fn заново.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Close освобождает ресурсы.
func (tp *TransactionalProducer) Close() {
	tp.producer.Flush(30000)
	tp.producer.Close()
}

// КОНТЕКСТ ТРАНЗАКЦИИ

// TransactionContext - контекст открытой транзакции.
// Передаётся в fn для produce сообщений и коммита офсетов.
type TransactionContext struct {
	producer *kafka.Producer
	topic    string
	logger   *zap.Logger
	ctx      context.Context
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
	var delivered kafka.Event
	select {
	case delivered = <-deliveryChan:
	case <-tc.ctx.Done():
		return tc.ctx.Err()
	}
	m := delivered.(*kafka.Message)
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
// offsets — список партиций со следующей позицией чтения: текущий offset + 1.
// consumerGroupMetadata — метаданные группы получателя, передающего свои offsets.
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
