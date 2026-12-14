// Получатель сообщений Kafka с идемпотентной обработкой.
//
// ТЕОРИЯ: УПРАВЛЕНИЕ ПОЗИЦИЕЙ ЧТЕНИЯ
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
//   Поэтому processor проверяет сохранённый результат платежа и записывает его вместе с offset.
//
// УРОВЕНЬ ИЗОЛЯЦИИ:
//   isolation.level=read_committed - consumer видит только закоммиченные
//   транзакции Kafka. Незакоммиченные сообщения от транзакционных producer'ов
//   просто не видны. Это важно когда producer использует транзакции.
//
// ПЕРЕРАСПРЕДЕЛЕНИЕ ПАРТИЦИЙ:
//   Когда consumer group меняется (добавился/упал consumer),
//   Kafka перераспределяет partitions между consumers (rebalance).
//   Каждое обработанное сообщение подтверждается синхронно до следующего Poll.
//   После перераспределения неподтверждённое сообщение может прийти снова; повтор защищён идемпотентностью в БД.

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
	// Экземпляры с одинаковым GroupID получают разные партиции одного топика.
	// Так работает горизонтальное масштабирование: число партиций ограничивает параллелизм группы.
	GroupID string

	// MaxPollIntervalMs - максимальное время между двумя Poll() вызовами.
	// Если получатель не вызывал Poll() дольше этого времени,
	// Kafka исключает его из группы и запускает перераспределение партиций.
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
		SessionTimeoutMs:  10000,  // 10 секунд до признания получателя недоступным при отсутствии heartbeat.
		FetchMinBytes:     1,      // Не ждём накопления
		FetchMaxWaitMs:    500,    // Не более 500 мс ожидания.
	}
}

// MessageHandler - функция обработки одного сообщения.
// Должна быть ИДЕМПОТЕНТНОЙ - может быть вызвана несколько раз с одним сообщением.
// При ошибке сообщение остаётся неподтверждённым для повтора или ручного восстановления.
// Некорректное необработанное сообщение должно вернуть ошибку; nil разрешает подтвердить его offset.
type MessageHandler func(ctx context.Context, event domain.PaymentEvent) error

// Consumer обрабатывает сообщения последовательно. Это ограничивает пропускную способность,
// зато позволяет соблюдать простое правило: не переходить к следующему сообщению до завершения текущего.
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
		// librdkafka отправляет heartbeat в фоновом режиме. Poll нужно вызывать
		// с интервалом меньше max.poll.interval.ms; это отдельный параметр от heartbeat.interval.ms.
		switch event := c.consumer.Poll(100).(type) {
		case *kafka.Message:
			if err := c.processMessage(ctx, event); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				// Отсутствие commit не возвращает локальную позицию чтения назад.
				// Останавливаемся, чтобы более поздний commit не пропустил проблемное сообщение.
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
		// Сохраняем исходное сообщение в Kafka для ручного разбора; не пропускаем его молча.
		return fmt.Errorf("invalid event at %s: %w", msg.TopicPartition, err)
	}
	if event.EventID == uuid.Nil || event.Payment.ID == uuid.Nil || msg.TopicPartition.Topic == nil {
		return fmt.Errorf("event is missing its event ID, payment ID or topic")
	}
	event.Payment.KafkaTopic = *msg.TopicPartition.Topic
	event.Payment.KafkaPartition = msg.TopicPartition.Partition
	event.Payment.KafkaOffset = int64(msg.TopicPartition.Offset)

	// Все попытки относятся к текущему сообщению. Ограничиваем общее время обработки,
	// чтобы временная ошибка не задержала следующий Poll дольше max.poll.interval.ms.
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

// Kafka хранит offset следующего сообщения для чтения. CommitMessage сам прибавляет единицу.
// При ошибке commit чтение останавливается; результат уже в PostgreSQL, поэтому повтор безопасен.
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
		// Успешно обработанные сообщения уже подтверждены синхронно.
		return kc.IncrementalUnassign(event.Partitions)
	}
	return nil
}

func (c *Consumer) GetConsumerGroupMetadata() (*kafka.ConsumerGroupMetadata, error) {
	return c.consumer.GetConsumerGroupMetadata()
}
