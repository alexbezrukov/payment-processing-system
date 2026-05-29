// Idempotent Kafka Producer - первый уровень защиты от дубликатов.
//
// ТЕОРИЯ:
// Обычный producer при сбое сети может отправить одно сообщение ДВАЖДЫ:
//   1. Producer отправляет сообщение брокеру
//   2. Брокер записывает и отвечает ACK
//   3. ACK теряется в сети
//   4. Producer не получил ACK -> считает что отправка не удалась -> ретраит
//   5. Брокер получает то же сообщение второй раз -> ДУБЛИРОВАНИЕ
//
// С enable.idempotence=true:
//   - Каждый producer получает уникальный Producer ID (PID)
//   - Каждое сообщение получает sequence number (0, 1, 2, ...)
//   - Брокер запоминает последний sequence number для каждого PID + partition
//   - При получении дубликата (тот же PID + sequence) брокер игнорирует его
//   - Producer получает "успешный" ACK (он же не знает что это был дубликат)
//
// ВАЖНО: Это защищает только в рамках ОДНОЙ сессии producer'а.
// Если producer перезапустился - он получит новый PID.
// Для cross-session гарантий нужны транзакции (см. transactional_producer.go).

package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.uber.org/zap"

	"payment-system/internal/domain"
)

// ProducerConfig - конфигурация Kafka producer.
// Каждый параметр задокументирован - важно понимать зачем он нужен.
type ProducerConfig struct {
	// Brokers - список брокеров в формате "host:port,host:port"
	Brokers string

	// Topic - топик куда отправляем платежи
	Topic string

	// EnableIdempotence - ВКЛЮЧИТЬ ОБЯЗАТЕЛЬНО для exactly-once на уровне producer.
	// Автоматически устанавливает: acks=all, retries=MAX_INT, max.in.flight=5
	EnableIdempotence bool

	// CompressionType - сжатие сообщений.
	// "snappy" - хороший баланс скорость/размер для JSON
	// "lz4" - быстрее snappy
	// "gzip" - лучшее сжатие но медленнее
	CompressionType string

	// LingerMs - сколько миллисекунд ждать перед отправкой батча.
	// 0 = отправлять немедленно (низкая latency, низкий throughput)
	// 5-20 = балансируем latency и throughput
	LingerMs int

	// BatchSize - максимальный размер батча в байтах
	BatchSize int
}

// DefaultProducerConfig - рекомендуемая конфигурация для production.
func DefaultProducerConfig(brokers, topic string) ProducerConfig {
	return ProducerConfig{
		Brokers:           brokers,
		Topic:             topic,
		EnableIdempotence: true, // ОБЯЗАТЕЛЬНО для exactly-once
		CompressionType:   "snappy",
		LingerMs:          5,
		BatchSize:         16384, // 16KB
	}
}

// Producer - обёртка над kafka.Producer с поддержкой:
// - Idempotent writes
// - Трейсинг через OpenTelemetry
// - Структурированное логирование
// - Метрики
type Producer struct {
	producer *kafka.Producer
	config   ProducerConfig
	logger   *zap.Logger
}

// NewProducer создаёт idempotent Kafka producer.
//
// Разбор конфигурации kafka.ConfigMap:
//
//	"bootstrap.servers" - точки входа в Kafka кластер.
//	  Не обязательно все брокеры - достаточно нескольких для начального соединения.
//	  После подключения producer узнаёт остальные из metadata.
//
//	"enable.idempotence" = true - КЛЮЧЕВОЙ ПАРАМЕТР.
//	  Включает следующее автоматически:
//	    - acks = all (ждём подтверждения от всех ISR)
//	    - retries = INT_MAX
//	    - max.in.flight.requests.per.connection = 5
//	  Нельзя включить idempotence с acks != all или retries = 0.
//
//	"acks" = "all" - ждём ACK от всех In-Sync Replicas.
//	  acks=0: fire and forget, нет гарантий
//	  acks=1: только от leader (быстро, но риск потери при падении leader)
//	  acks=all (-1): от всех ISR (медленно, максимальные гарантии)
//
//	"retries" - количество повторных попыток при ошибке.
//	  С idempotence safe делать MAX_INT - дубликатов не будет.
//
//	"max.in.flight.requests.per.connection" = 5
//	  Максимум 5 незакоммиченных запросов одновременно.
//	  С idempotence можно 5 (порядок гарантирован Kafka).
//	  Без idempotence нужно 1 иначе при ретраях возможна перестановка сообщений.
//
//	"compression.type" - алгоритм сжатия.
//
//	"linger.ms" - задержка перед отправкой батча.
//	  Kafka накапливает сообщения и отправляет батчем - это эффективнее.
//
//	"delivery.timeout.ms" - максимальное время попытки доставки.
//	  Если за это время не получили ACK - failure.
//
//	"socket.keepalive.enable" - TCP keepalive для обнаружения упавших соединений.
func NewProducer(cfg ProducerConfig, logger *zap.Logger) (*Producer, error) {
	configMap := kafka.ConfigMap{
		"bootstrap.servers":       cfg.Brokers,
		"enable.idempotence":      cfg.EnableIdempotence,
		"compression.type":        cfg.CompressionType,
		"linger.ms":               cfg.LingerMs,
		"batch.size":              cfg.BatchSize,
		"delivery.timeout.ms":     120000, // 2 минуты
		"socket.keepalive.enable": true,
		"statistics.interval.ms":  5000, // метрики каждые 5 сек

		// Эти параметры автоматически устанавливаются enable.idempotence=true,
		// но явно прописываем для документации:
		// "acks":                             "all",
		// "retries":                          INT_MAX,
		// "max.in.flight.requests.per.connection": 5,
	}

	p, err := kafka.NewProducer(&configMap)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka producer: %w", err)
	}

	producer := &Producer{
		producer: p,
		config:   cfg,
		logger:   logger,
	}

	// Запускаем горутину для обработки событий доставки.
	// Kafka producer асинхронный: Send() не блокирует.
	// Результат доставки приходит через канал Events.
	go producer.handleDeliveryReports()

	logger.Info("kafka producer created",
		zap.String("brokers", cfg.Brokers),
		zap.String("topic", cfg.Topic),
		zap.Bool("idempotence", cfg.EnableIdempotence),
	)

	return producer, nil
}

// PublishPaymentEvent публикует событие платежа в Kafka.
//
// КЛЮЧЕВОЕ РЕШЕНИЕ: Message Key = PaymentID
// Kafka гарантирует, что все сообщения с одинаковым key попадают в одну partition.
// Это означает:
//   - Все события одного платежа (created, updated, completed) - в порядке
//   - Consumer обрабатывает их последовательно
//   - Нет race condition когда payment.completed обработается раньше payment.created
//
// Если бы key был случайным - события могли бы оказаться в разных partitions
// и прийти к consumer в произвольном порядке.
func (p *Producer) PublishPaymentEvent(ctx context.Context, event domain.PaymentEvent) error {
	ctx, span := otel.Tracer("kafka-producer").Start(ctx, "PublishPaymentEvent")
	defer span.End()

	span.SetAttributes(
		attribute.String("payment.id", event.Payment.ID.String()),
		attribute.String("event.type", string(event.EventType)),
		attribute.String("kafka.topic", p.config.Topic),
	)

	// Сериализуем event в JSON
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal payment event: %w", err)
	}

	// Инжектируем trace context в Kafka headers.
	// Это позволяет связать span на producer стороне со span на consumer стороне.
	// Без этого каждый микросервис имел бы отдельный изолированный trace.
	headers := make([]kafka.Header, 0)
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for k, v := range carrier {
		headers = append(headers, kafka.Header{Key: k, Value: []byte(v)})
	}

	// Добавляем метаданные в headers
	headers = append(headers,
		kafka.Header{Key: "event-type", Value: []byte(event.EventType)},
		kafka.Header{Key: "event-id", Value: []byte(event.EventID.String())},
		kafka.Header{Key: "schema-version", Value: []byte("1")},
	)

	// Message Key = PaymentID обеспечивает ordering в пределах одного платежа
	messageKey := event.Payment.ID.String()

	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &p.config.Topic,
			Partition: kafka.PartitionAny, // Kafka выберет partition по hash(key)
		},
		Key:     []byte(messageKey),
		Value:   payload,
		Headers: headers,
		// Timestamp добавляется автоматически
	}

	// Produce() асинхронный - не блокирует.
	// Результат придёт в канал Events (обрабатывается в handleDeliveryReports).
	// Если канал p.producer.Events() переполнен - блокируется.
	deliveryChan := make(chan kafka.Event, 1)

	if err := p.producer.Produce(msg, deliveryChan); err != nil {
		span.RecordError(err)
		return fmt.Errorf("failed to produce message: %w", err)
	}

	// Ждём подтверждения доставки (синхронно в рамках этого вызова).
	// Это даёт нам синхронный API при асинхронном producer.
	// Trade-off: latency выше, но зато мы знаем результат немедленно.
	select {
	case e := <-deliveryChan:
		m := e.(*kafka.Message)
		if m.TopicPartition.Error != nil {
			span.RecordError(m.TopicPartition.Error)
			return fmt.Errorf("delivery failed: %w", m.TopicPartition.Error)
		}

		p.logger.Debug("message delivered",
			zap.String("payment_id", event.Payment.ID.String()),
			zap.String("topic", *m.TopicPartition.Topic),
			zap.Int32("partition", m.TopicPartition.Partition),
			zap.Int64("offset", int64(m.TopicPartition.Offset)),
		)

		span.SetAttributes(
			attribute.Int("kafka.partition", int(m.TopicPartition.Partition)),
			attribute.Int64("kafka.offset", int64(m.TopicPartition.Offset)),
		)

		return nil

	case <-ctx.Done():
		return fmt.Errorf("context cancelled while waiting for delivery: %w", ctx.Err())
	}
}

// handleDeliveryReports обрабатывает асинхронные события от producer.
// Запускается в отдельной горутине при создании producer.
//
// Kafka producer использует внутреннюю очередь и batching.
// Events() канал получает:
//   - *kafka.Message с Err = nil: успешная доставка
//   - *kafka.Message с Err != nil: ошибка доставки
//   - *kafka.Stats: статистика (если настроено statistics.interval.ms)
func (p *Producer) handleDeliveryReports() {
	for e := range p.producer.Events() {
		switch ev := e.(type) {
		case *kafka.Message:
			if ev.TopicPartition.Error != nil {
				p.logger.Error("message delivery failed",
					zap.Error(ev.TopicPartition.Error),
					zap.String("topic", *ev.TopicPartition.Topic),
					zap.Int32("partition", ev.TopicPartition.Partition),
				)
			}

		case kafka.Error:
			// Глобальные ошибки producer (потеря соединения с брокером, etc.)
			p.logger.Error("kafka producer error",
				zap.Int("code", int(ev.Code())),
				zap.Error(ev),
			)

		case *kafka.Stats:
			// Здесь можно парсить JSON статистику и отправлять в Prometheus
			p.logger.Debug("kafka producer stats received")
		}
	}
}

// Flush ждёт пока все буферизованные сообщения будут доставлены или отклонены.
// Вызывать при graceful shutdown сервиса.
// timeoutMs - максимальное время ожидания в миллисекундах.
func (p *Producer) Flush(timeoutMs int) {
	remaining := p.producer.Flush(timeoutMs)
	if remaining > 0 {
		p.logger.Warn("not all messages were flushed",
			zap.Int("remaining", remaining),
		)
	}
}

// Close освобождает ресурсы producer.
// Сначала всегда вызывай Flush!
func (p *Producer) Close() {
	p.Flush(30000) // 30 секунд на flush
	p.producer.Close()
	p.logger.Info("kafka producer closed")
}

// ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ

// CreatePaymentEvent создаёт PaymentEvent из Payment.
// Централизованное место создания событий - не разбросано по коду.
func CreatePaymentEvent(payment domain.Payment, eventType domain.EventType) domain.PaymentEvent {
	return domain.PaymentEvent{
		EventID:   uuid.New(),
		EventType: eventType,
		EventTime: time.Now().UTC(),
		Version:   1,
		Payment:   payment,
	}
}
