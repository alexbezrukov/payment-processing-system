// Kafka Consumer с exactly-once обработкой.
//
// ТЕОРИЯ: Offset Management
//
// Kafka хранит позицию чтения (offset) для каждого consumer group + partition.
// Consumer периодически "коммитит" offset - говорит "я обработал до сюда".
//
// ПРОБЛЕМА с автоматическим коммитом (enable.auto.commit=true):
//   Kafka автоматически коммитит offset каждые auto.commit.interval.ms.
//   Если consumer закоммитил offset ДО того как обработал сообщение:
//   - Consumer падает
//   - Новый consumer начинает с закоммиченного offset
//   - Сообщение пропущено! (at-most-once)
//
//   Если consumer обработал сообщение но НЕ закоммитил offset:
//   - Consumer падает
//   - Новый consumer читает то же сообщение снова
//   - Дублирование! (at-least-once)
//
// РЕШЕНИЕ: Ручное управление offset + идемпотентная обработка.
//   enable.auto.commit=false
//   Коммитим offset ТОЛЬКО после успешной записи в БД.
//   Но даже тогда остаётся окно между записью в БД и коммитом offset.
//   Поэтому нужна идемпотентность в БД (idempotency_keys таблица).
//
// ISOLATION LEVEL:
//   isolation.level=read_committed - consumer видит только закоммиченные
//   транзакции Kafka. Незакоммиченные сообщения от транзакционных producer'ов
//   просто не видны. Это важно когда producer использует транзакции.
//
// REBALANCE:
//   Когда consumer group меняется (добавился/упал consumer),
//   Kafka перераспределяет partitions между consumers (rebalance).
//   Each completed message is committed synchronously before the next Poll.
//   Rebalance can replay an uncommitted message; database idempotency makes that safe.

package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.uber.org/zap"

	"payment-system/internal/domain"
)

// ConsumerConfig - конфигурация Kafka consumer.
type ConsumerConfig struct {
	Brokers string
	Topic   string

	// GroupID - идентификатор consumer group.
	// Все instances с одинаковым GroupID читают из разных partitions одного топика.
	// Это horizontal scaling: N instances = читаем из N partitions параллельно.
	GroupID string

	// MaxPollIntervalMs - максимальное время между двумя Poll() вызовами.
	// Если consumer не вызывал Poll() дольше этого времени,
	// Kafka считает его мёртвым и триггерит rebalance.
	// Должно быть > максимального времени обработки одного сообщения.
	MaxPollIntervalMs int

	// SessionTimeoutMs - таймаут heartbeat.
	// Если consumer не отправлял heartbeat дольше - считается мёртвым.
	SessionTimeoutMs int

	// FetchMinBytes - минимальный размер данных для fetch запроса.
	// Позволяет брокеру накапливать данные для батчинга.
	FetchMinBytes int

	// FetchMaxWaitMs - максимальное время ожидания если меньше FetchMinBytes.
	FetchMaxWaitMs int
}

// DefaultConsumerConfig - рекомендуемая конфигурация.
func DefaultConsumerConfig(brokers, topic, groupID string) ConsumerConfig {
	return ConsumerConfig{
		Brokers:           brokers,
		Topic:             topic,
		GroupID:           groupID,
		MaxPollIntervalMs: 300000, // 5 минут - время на обработку одного сообщения
		SessionTimeoutMs:  10000,  // 10 секунд heartbeat
		FetchMinBytes:     1,      // Не ждём накопления
		FetchMaxWaitMs:    500,    // 500ms максимум
	}
}

// MessageHandler - функция обработки одного сообщения.
// Должна быть ИДЕМПОТЕНТНОЙ - может быть вызвана несколько раз с одним сообщением.
// Errors preserve the uncommitted message for retry or operator recovery.
// Return an error for an unhandled invalid message; nil permits its offset to commit.
type MessageHandler func(ctx context.Context, event domain.PaymentEvent) error

// Consumer processes one message at a time. This intentionally trades throughput
// for a clear rule: never advance past a message that has not finished.
type Consumer struct {
	consumer *kafka.Consumer
	config   ConsumerConfig
	handler  MessageHandler
	logger   *zap.Logger
}

func NewConsumer(cfg ConsumerConfig, handler MessageHandler, logger *zap.Logger) (*Consumer, error) {
	configMap := kafka.ConfigMap{
		"bootstrap.servers":             cfg.Brokers,
		"group.id":                      cfg.GroupID,
		"auto.offset.reset":             "earliest",
		"enable.auto.commit":            false,
		"enable.auto.offset.store":      false,
		"isolation.level":               "read_committed",
		"max.poll.interval.ms":          cfg.MaxPollIntervalMs,
		"session.timeout.ms":            cfg.SessionTimeoutMs,
		"fetch.min.bytes":               cfg.FetchMinBytes,
		"fetch.wait.max.ms":             cfg.FetchMaxWaitMs,
		"partition.assignment.strategy": "cooperative-sticky",
		"socket.keepalive.enable":       true,
		"heartbeat.interval.ms":         max(1, cfg.SessionTimeoutMs/3),
	}
	kc, err := kafka.NewConsumer(&configMap)
	if err != nil {
		return nil, fmt.Errorf("create consumer: %w", err)
	}
	c := &Consumer{consumer: kc, config: cfg, handler: handler, logger: logger}
	if err := kc.Subscribe(cfg.Topic, c.rebalanceCallback); err != nil {
		_ = kc.Close()
		return nil, fmt.Errorf("subscribe: %w", err)
	}
	return c, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	defer c.consumer.Close()
	for ctx.Err() == nil {
		// librdkafka sends heartbeats in the background. Poll must be called
		// within max.poll.interval.ms, not within heartbeat.interval.ms.
		switch event := c.consumer.Poll(100).(type) {
		case *kafka.Message:
			if err := c.processMessage(ctx, event); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				// Not committing does NOT rewind the local consumer position.
				// Stop rather than reading a later message and committing over it.
				return err
			}
		case kafka.Error:
			if event.IsFatal() {
				return event
			}
			c.logger.Warn("Kafka error", zap.Error(event))
		}
	}
	return nil
}

func (c *Consumer) processMessage(ctx context.Context, msg *kafka.Message) error {
	carrier := propagation.MapCarrier{}
	for _, header := range msg.Headers {
		carrier[header.Key] = string(header.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	ctx, span := otel.Tracer("kafka-consumer").Start(ctx, "ProcessMessage")
	defer span.End()

	var event domain.PaymentEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		// Keep the raw record in Kafka for operator inspection; never silently drop it.
		return fmt.Errorf("invalid event at %s: %w", msg.TopicPartition, err)
	}
	if event.EventID == uuid.Nil || event.Payment.ID == uuid.Nil || msg.TopicPartition.Topic == nil {
		return fmt.Errorf("event is missing its event ID, payment ID or topic")
	}
	event.Payment.KafkaTopic = *msg.TopicPartition.Topic
	event.Payment.KafkaPartition = msg.TopicPartition.Partition
	event.Payment.KafkaOffset = int64(msg.TopicPartition.Offset)

	// All attempts operate on THIS message. Bound the total processing time
	// so a temporary failure cannot block polling beyond max.poll.interval.ms.
	attemptCtx, cancel := context.WithTimeout(ctx, time.Duration(c.config.MaxPollIntervalMs)*time.Millisecond/2)
	defer cancel()
	const maxAttempts = 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := c.handler(attemptCtx, event)
		if err == nil {
			return c.commitOffset(msg)
		}
		if attempt == maxAttempts {
			return fmt.Errorf("message %s failed after %d attempts: %w", msg.TopicPartition, attempt, err)
		}
		c.logger.Warn("retrying the same message", zap.Int("attempt", attempt), zap.Error(err))
		select {
		case <-attemptCtx.Done():
			return attemptCtx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
	return nil
}

// Kafka stores the NEXT offset to read. CommitMessage adds one for us.
// A failed commit stops consumption; replay is safe because the result is in PG.
func (c *Consumer) commitOffset(msg *kafka.Message) error {
	committed, err := c.consumer.CommitMessage(msg)
	if err != nil {
		return fmt.Errorf("commit message: %w", err)
	}
	for _, partition := range committed {
		if partition.Error != nil {
			return fmt.Errorf("commit partition: %w", partition.Error)
		}
	}
	return nil
}

func (c *Consumer) rebalanceCallback(kc *kafka.Consumer, event kafka.Event) error {
	switch event := event.(type) {
	case kafka.AssignedPartitions:
		return kc.IncrementalAssign(event.Partitions)
	case kafka.RevokedPartitions:
		// Successful messages have already been committed synchronously.
		return kc.IncrementalUnassign(event.Partitions)
	}
	return nil
}

func (c *Consumer) GetConsumerGroupMetadata() (*kafka.ConsumerGroupMetadata, error) {
	return c.consumer.GetConsumerGroupMetadata()
}
