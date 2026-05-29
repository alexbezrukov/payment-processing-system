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
//   Во время rebalance нужно закоммитить все обработанные offsets!
//   Иначе новый consumer начнёт с последнего committed offset
//   и пропустит или задублирует сообщения.

package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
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
// Возвращает ошибку только при retryable проблемах.
// Для non-retryable (невалидное сообщение) - логировать и возвращать nil.
type MessageHandler func(ctx context.Context, event domain.PaymentEvent) error

// Consumer - Kafka consumer с exactly-once семантикой.
type Consumer struct {
	consumer *kafka.Consumer
	config   ConsumerConfig
	handler  MessageHandler
	logger   *zap.Logger

	// pendingOffsets - offsets для коммита после успешной обработки.
	// key: "topic:partition", value: offset
	pendingOffsets map[string]kafka.TopicPartition
}

// NewConsumer создаёт Consumer.
//
// КОНФИГУРАЦИЯ РАЗБОР:
//
//	"auto.offset.reset" = "earliest"
//	  Что делать если нет committed offset (новая consumer group)?
//	  "earliest" - читать с начала топика
//	  "latest" - читать только новые сообщения (пропустить историю)
//	  В production для платежей всегда "earliest" чтобы не пропустить ни одного.
//
//	"enable.auto.commit" = false
//	  КРИТИЧЕСКИ ВАЖНО для exactly-once!
//	  Отключаем автоматический коммит, коммитим вручную после обработки.
//
//	"isolation.level" = "read_committed"
//	  Видим только закоммиченные сообщения от транзакционных producer'ов.
//	  Если producer использует транзакции - незакоммиченные сообщения невидимы.
//
//	"max.poll.interval.ms" - сколько можно обрабатывать одно сообщение.
//	  Если обработка занимает больше - Kafka думает что consumer завис.
//	  Устанавливай с запасом относительно реального времени обработки.
//
//	"partition.assignment.strategy" = "cooperative-sticky"
//	  Новая стратегия rebalance (Kafka 2.4+).
//	  "Cooperative" означает что rebalance инкрементальный:
//	  consumer не теряет все партиции сразу, только переназначаемые.
//	  "Sticky" означает что consumer старается сохранить свои партиции.
//	  Это снижает количество rebalances и их стоимость.
func NewConsumer(cfg ConsumerConfig, handler MessageHandler, logger *zap.Logger) (*Consumer, error) {
	configMap := kafka.ConfigMap{
		"bootstrap.servers":             cfg.Brokers,
		"group.id":                      cfg.GroupID,
		"auto.offset.reset":             "earliest",
		"enable.auto.commit":            false, // ВАЖНО: ручной коммит
		"isolation.level":               "read_committed",
		"max.poll.interval.ms":          cfg.MaxPollIntervalMs,
		"session.timeout.ms":            cfg.SessionTimeoutMs,
		"fetch.min.bytes":               cfg.FetchMinBytes,
		"fetch.wait.max.ms":             cfg.FetchMaxWaitMs,
		"partition.assignment.strategy": "cooperative-sticky",
		"socket.keepalive.enable":       true,
		// heartbeat.interval.ms должен быть < session.timeout.ms / 3
		"heartbeat.interval.ms": 3000,
	}

	c, err := kafka.NewConsumer(&configMap)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka consumer: %w", err)
	}

	consumer := &Consumer{
		consumer:       c,
		config:         cfg,
		handler:        handler,
		logger:         logger,
		pendingOffsets: make(map[string]kafka.TopicPartition),
	}

	// Подписываемся на топик с rebalance callback.
	// Callback вызывается Kafka при изменении partition assignment.
	if err := c.Subscribe(cfg.Topic, consumer.rebalanceCallback); err != nil {
		c.Close()
		return nil, fmt.Errorf("failed to subscribe: %w", err)
	}

	logger.Info("kafka consumer created",
		zap.String("brokers", cfg.Brokers),
		zap.String("topic", cfg.Topic),
		zap.String("group_id", cfg.GroupID),
	)

	return consumer, nil
}

// Run запускает основной цикл обработки сообщений.
// Блокирует до ctx.Done() или критической ошибки.
func (c *Consumer) Run(ctx context.Context) error {
	c.logger.Info("starting consumer loop")

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("consumer context cancelled, shutting down")
			return c.shutdown()
		default:
			if err := c.processOnce(ctx); err != nil {
				c.logger.Error("processing error", zap.Error(err))
				// Небольшая задержка перед ретраем чтобы не спамить логи
				time.Sleep(100 * time.Millisecond)
			}
		}
	}
}

// processOnce обрабатывает одно сообщение (или таймаут если нет сообщений).
func (c *Consumer) processOnce(ctx context.Context) error {
	// Poll() ждёт сообщение до 100ms.
	// Это также отправляет heartbeats брокеру.
	// ВАЖНО: вызывать Poll() достаточно часто - не реже чем heartbeat.interval.ms.
	event := c.consumer.Poll(100)
	if event == nil {
		return nil // Таймаут - нет сообщений
	}

	switch e := event.(type) {
	case *kafka.Message:
		return c.processMessage(ctx, e)

	case kafka.Error:
		// Не все ошибки критические.
		// kafka.ErrAllBrokersDown - критическая, нужно перезапустить
		// kafka.ErrUnknownMemberId - rebalance, ожидаемо
		if e.Code() == kafka.ErrAllBrokersDown {
			return fmt.Errorf("all brokers down: %w", e)
		}
		c.logger.Warn("kafka error (non-fatal)", zap.Error(e))
		return nil

	case kafka.PartitionEOF:
		// Достигли конца партиции - нет новых сообщений.
		// Нормальная ситуация, не ошибка.
		c.logger.Debug("reached partition EOF",
			zap.String("topic", *e.Topic),
			zap.Int32("partition", e.Partition),
		)
		return nil

	default:
		// Другие события (rebalance обрабатывается через callback)
		return nil
	}
}

// processMessage обрабатывает одно сообщение из Kafka.
//
// Порядок операций:
//  1. Десериализуем сообщение
//  2. Извлекаем trace context (для distributed tracing)
//  3. Вызываем handler (записывает в PostgreSQL идемпотентно)
//  4. Коммитим offset (ТОЛЬКО после успешной записи)
//
// Если шаг 3 упал - НЕ коммитим offset.
// Kafka снова пришлёт это сообщение (at-least-once на уровне Kafka).
// Идемпотентность в PostgreSQL гарантирует что обработаем ровно один раз.
func (c *Consumer) processMessage(ctx context.Context, msg *kafka.Message) error {
	// Извлекаем trace context из headers для distributed tracing
	carrier := propagation.MapCarrier{}
	for _, header := range msg.Headers {
		carrier[header.Key] = string(header.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)

	ctx, span := otel.Tracer("kafka-consumer").Start(ctx, "ProcessMessage")
	defer span.End()

	// Десериализуем событие
	var event domain.PaymentEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		// Невалидное сообщение - логируем и ПРОПУСКАЕМ (не ретраим).
		// Ретрай не поможет - данные невалидны.
		// В production: отправить в Dead Letter Queue для анализа.
		c.logger.Error("failed to unmarshal event, skipping",
			zap.Error(err),
			zap.ByteString("raw_message", msg.Value),
			zap.Int32("partition", msg.TopicPartition.Partition),
			zap.Int64("offset", int64(msg.TopicPartition.Offset)),
		)
		// Коммитим offset - сообщение обработано (хоть и с ошибкой)
		c.commitOffset(msg)
		return nil
	}

	c.logger.Info("processing payment event",
		zap.String("event_type", string(event.EventType)),
		zap.String("payment_id", event.Payment.ID.String()),
		zap.Int32("partition", msg.TopicPartition.Partition),
		zap.Int64("offset", int64(msg.TopicPartition.Offset)),
	)

	// Сохраняем offset в event для записи в PostgreSQL
	// (атомарно с платежом в одной транзакции)
	event.Payment.KafkaTopic = *msg.TopicPartition.Topic
	event.Payment.KafkaPartition = msg.TopicPartition.Partition
	event.Payment.KafkaOffset = int64(msg.TopicPartition.Offset)

	// Вызываем handler - должен быть идемпотентным!
	if err := c.handler(ctx, event); err != nil {
		c.logger.Error("handler failed, will retry",
			zap.Error(err),
			zap.String("payment_id", event.Payment.ID.String()),
		)
		// НЕ коммитим offset - Kafka повторит сообщение
		return err
	}

	// Коммитим offset только после успешной обработки
	c.commitOffset(msg)

	return nil
}

// commitOffset добавляет offset в pending и периодически коммитит в Kafka.
//
// Коммит каждого сообщения по отдельности - дорого (один RPC на сообщение).
// Более эффективно: коммитить батчем.
//
// ВАЖНО: в Kafka коммитится offset+1 (следующий для чтения), не текущий.
func (c *Consumer) commitOffset(msg *kafka.Message) {
	// Kafka ожидает offset+1 - начало следующего непрочитанного
	nextOffset := kafka.TopicPartition{
		Topic:     msg.TopicPartition.Topic,
		Partition: msg.TopicPartition.Partition,
		Offset:    msg.TopicPartition.Offset + 1,
	}

	key := fmt.Sprintf("%s:%d", *msg.TopicPartition.Topic, msg.TopicPartition.Partition)
	c.pendingOffsets[key] = nextOffset

	// Коммитим асинхронно (CommitAsync не блокирует)
	// Для exactly-once нужен CommitSync - блокирует до подтверждения.
	// Trade-off: latency vs надёжность.
	offsets := make([]kafka.TopicPartition, 0, len(c.pendingOffsets))
	for _, o := range c.pendingOffsets {
		offsets = append(offsets, o)
	}

	committed, err := c.consumer.CommitOffsets(offsets)
	if err != nil {
		c.logger.Error("failed to commit offsets", zap.Error(err))
		return
	}

	// Проверяем каждый committed offset
	for _, tp := range committed {
		if tp.Error != nil {
			c.logger.Error("offset commit error",
				zap.Error(tp.Error),
				zap.String("topic", *tp.Topic),
				zap.Int32("partition", tp.Partition),
			)
		}
	}

	// Очищаем pending после успешного коммита
	c.pendingOffsets = make(map[string]kafka.TopicPartition)
}

// rebalanceCallback вызывается Kafka при rebalance.
//
// Rebalance происходит когда:
//   - Добавился новый consumer в group
//   - Consumer упал или таймаут
//   - Добавились/удалились partitions топика
//
// При "revoke" (отнятие partition):
//   - ОБЯЗАТЕЛЬНО коммитим pending offsets
//   - Иначе новый consumer начнёт с последнего committed offset
//     и может пропустить или задублировать обработку
//
// Cooperative rebalance (cooperative-sticky) работает иначе чем Eager:
//   - COOPERATIVE_ASSIGN: новые partitions назначены нам
//   - COOPERATIVE_REVOKE: partitions у нас забирают
//     Это позволяет не останавливать весь consumer group на время rebalance.
func (c *Consumer) rebalanceCallback(kc *kafka.Consumer, event kafka.Event) error {
	switch e := event.(type) {
	case kafka.AssignedPartitions:
		c.logger.Info("partitions assigned",
			zap.Int("count", len(e.Partitions)),
		)
		// Используем IncrementalAssign для cooperative rebalance
		return kc.IncrementalAssign(e.Partitions)

	case kafka.RevokedPartitions:
		c.logger.Info("partitions revoked, committing offsets",
			zap.Int("count", len(e.Partitions)),
		)

		// Коммитим все pending offsets перед тем как отдать partitions!
		if len(c.pendingOffsets) > 0 {
			offsets := make([]kafka.TopicPartition, 0, len(c.pendingOffsets))
			for _, o := range c.pendingOffsets {
				offsets = append(offsets, o)
			}
			if _, err := kc.CommitOffsets(offsets); err != nil {
				c.logger.Error("failed to commit offsets on revoke", zap.Error(err))
			}
			c.pendingOffsets = make(map[string]kafka.TopicPartition)
		}

		return kc.IncrementalUnassign(e.Partitions)
	}
	return nil
}

// GetConsumerGroupMetadata возвращает метаданные для транзакционного commit offset.
// Используется в TransactionalProducer.CommitConsumerOffsets.
func (c *Consumer) GetConsumerGroupMetadata() (*kafka.ConsumerGroupMetadata, error) {
	return c.consumer.GetConsumerGroupMetadata()
}

// shutdown выполняет graceful shutdown consumer.
func (c *Consumer) shutdown() error {
	c.logger.Info("shutting down consumer")

	// Коммитим все накопленные offsets
	if len(c.pendingOffsets) > 0 {
		offsets := make([]kafka.TopicPartition, 0, len(c.pendingOffsets))
		for _, o := range c.pendingOffsets {
			offsets = append(offsets, o)
		}
		if _, err := c.consumer.CommitOffsets(offsets); err != nil {
			c.logger.Error("failed to commit offsets on shutdown", zap.Error(err))
		}
	}

	if err := c.consumer.Close(); err != nil {
		return fmt.Errorf("failed to close consumer: %w", err)
	}

	c.logger.Info("consumer shut down successfully")
	return nil
}
