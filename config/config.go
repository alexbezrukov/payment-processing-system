// Централизованная конфигурация.
//
// Принцип: 12-Factor App (https://12factor.net/config)
// Конфигурация живёт в переменных окружения, не в файлах.
// Это позволяет менять настройки без пересборки образа.
//
// Иерархия приоритетов:
//   1. Переменные окружения (наивысший приоритет)
//   2. Файл .env — только после загрузки в оболочке; приложение само его не читает.
//   3. Значения по умолчанию (наименьший)
//
// В рабочей среде: переменные из Kubernetes Secrets / AWS SSM Parameter Store.
// Никогда не коммить .env файл с настоящими учётными данными!

package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config - полная конфигурация приложения.
// Разделена на секции по компонентам.
type Config struct {
	Service   ServiceConfig
	HTTP      HTTPConfig
	Kafka     KafkaConfig
	Postgres  PostgresConfig
	Telemetry TelemetryConfig
}

// ServiceConfig - метаданные сервиса.
type ServiceConfig struct {
	Name        string // "payment-api" или "payment-processor"
	Version     string // семантическая версия: "1.2.3"
	Environment string // Среда: "production", "staging" или "development".
}

// HTTPConfig - конфигурация HTTP сервера.
type HTTPConfig struct {
	ListenAddr      string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	ShutdownTimeout time.Duration
}

// KafkaConfig - конфигурация Kafka.
type KafkaConfig struct {
	// Brokers - список через запятую: "kafka1:9092,kafka2:9092,kafka3:9092"
	Brokers string

	// Topic - основной топик платежей
	Topic string

	// DLQTopic - Dead Letter Queue для необработанных сообщений
	DLQTopic string

	// ConsumerGroupID — группа получателей для обработчика платежей.
	// ВАЖНО: менять осознанно: смена группы может вызвать повторное чтение истории.
	// Если сменил group.id - consumer начнёт читать с offset=earliest
	// и обработает все исторические сообщения заново.
	ConsumerGroupID string

	// Настройки отправителя
	EnableIdempotence      bool
	ProducerLingerMs       int
	ProducerBatchSizeBytes int

	// Настройки получателя
	MaxPollIntervalMs int
	SessionTimeoutMs  int
}

// PostgresConfig - конфигурация PostgreSQL.
type PostgresConfig struct {
	// DSN — строка подключения к базе данных.
	// Формат: "postgres://user:password@host:5432/dbname?sslmode=require"
	// В рабочей среде: sslmode=require (не disable!)
	DSN string

	// Настройки пула соединений
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration

	// Настройки публикации из outbox
	OutboxPollInterval time.Duration
	OutboxBatchSize    int
}

// TelemetryConfig — настройки трассировки и метрик.
type TelemetryConfig struct {
	MetricsPort    string
	ServiceName    string
	ServiceVersion string
	Environment    string
}

// LoadAPIConfig загружает конфигурацию для Payment API.
func LoadAPIConfig() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:        getEnv("SERVICE_NAME", "payment-api"),
			Version:     getEnv("SERVICE_VERSION", "1.0.0"),
			Environment: getEnv("ENVIRONMENT", "development"),
		},
		HTTP: HTTPConfig{
			ListenAddr:      getEnv("LISTEN_ADDR", ":8080"),
			ReadTimeout:     getDuration("HTTP_READ_TIMEOUT", 10*time.Second),
			WriteTimeout:    getDuration("HTTP_WRITE_TIMEOUT", 30*time.Second),
			IdleTimeout:     getDuration("HTTP_IDLE_TIMEOUT", 60*time.Second),
			ShutdownTimeout: getDuration("HTTP_SHUTDOWN_TIMEOUT", 30*time.Second),
		},
		Kafka: KafkaConfig{
			Brokers:                getEnv("KAFKA_BROKERS", "localhost:9092"),
			Topic:                  getEnv("KAFKA_TOPIC", "payments"),
			DLQTopic:               getEnv("KAFKA_DLQ_TOPIC", "payments.dlq"),
			EnableIdempotence:      getBool("KAFKA_ENABLE_IDEMPOTENCE", true),
			ProducerLingerMs:       getInt("KAFKA_PRODUCER_LINGER_MS", 5),
			ProducerBatchSizeBytes: getInt("KAFKA_PRODUCER_BATCH_SIZE", 16384),
		},
		Postgres: PostgresConfig{
			DSN:                getRequiredEnv("DATABASE_URL"),
			MaxOpenConns:       getInt("PG_MAX_OPEN_CONNS", 25),
			MaxIdleConns:       getInt("PG_MAX_IDLE_CONNS", 10),
			ConnMaxLifetime:    getDuration("PG_CONN_MAX_LIFETIME", 5*time.Minute),
			ConnMaxIdleTime:    getDuration("PG_CONN_MAX_IDLE_TIME", 1*time.Minute),
			OutboxPollInterval: getDuration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond),
			OutboxBatchSize:    getInt("OUTBOX_BATCH_SIZE", 100),
		},
		Telemetry: TelemetryConfig{
			MetricsPort:    getEnv("METRICS_PORT", ":8081"),
			ServiceName:    getEnv("SERVICE_NAME", "payment-api"),
			ServiceVersion: getEnv("SERVICE_VERSION", "1.0.0"),
			Environment:    getEnv("ENVIRONMENT", "development"),
		},
	}

	if cfg.Postgres.OutboxPollInterval <= 0 || cfg.Postgres.OutboxBatchSize <= 0 {
		return nil, fmt.Errorf("outbox poll interval and batch size must be positive")
	}
	return cfg, cfg.validate()
}

// LoadProcessorConfig загружает конфигурацию для Payment Processor.
func LoadProcessorConfig() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:        getEnv("SERVICE_NAME", "payment-processor"),
			Version:     getEnv("SERVICE_VERSION", "1.0.0"),
			Environment: getEnv("ENVIRONMENT", "development"),
		},
		Kafka: KafkaConfig{
			Brokers:  getEnv("KAFKA_BROKERS", "localhost:9092"),
			Topic:    getEnv("KAFKA_TOPIC", "payments"),
			DLQTopic: getEnv("KAFKA_DLQ_TOPIC", "payments.dlq"),

			// Consumer Group ID — идентификатор группы; его смена может вызвать повторное чтение истории.
			// "payment-processor-v1"-> "payment-processor-v2" при смене логики
			ConsumerGroupID: getEnv("KAFKA_CONSUMER_GROUP_ID", "payment-processor-v1"),

			MaxPollIntervalMs: getInt("KAFKA_MAX_POLL_INTERVAL_MS", 300000),
			SessionTimeoutMs:  getInt("KAFKA_SESSION_TIMEOUT_MS", 10000),
		},
		Postgres: PostgresConfig{
			DSN:             getRequiredEnv("DATABASE_URL"),
			MaxOpenConns:    getInt("PG_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getInt("PG_MAX_IDLE_CONNS", 10),
			ConnMaxLifetime: getDuration("PG_CONN_MAX_LIFETIME", 5*time.Minute),
			ConnMaxIdleTime: getDuration("PG_CONN_MAX_IDLE_TIME", 1*time.Minute),
		},
		Telemetry: TelemetryConfig{
			MetricsPort:    getEnv("METRICS_PORT", ":8082"),
			ServiceName:    getEnv("SERVICE_NAME", "payment-processor"),
			ServiceVersion: getEnv("SERVICE_VERSION", "1.0.0"),
			Environment:    getEnv("ENVIRONMENT", "development"),
		},
	}

	return cfg, cfg.validate()
}

// validate проверяет корректность конфигурации.
// Падаем быстро при старте если конфигурация неверна,
// а не при первом использовании.
func (c *Config) validate() error {
	if c.Postgres.MaxOpenConns <= 0 || c.Postgres.MaxIdleConns < 0 || c.Postgres.MaxIdleConns > c.Postgres.MaxOpenConns {
		return fmt.Errorf("invalid PostgreSQL connection pool limits")
	}
	if c.Postgres.DSN == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.Kafka.Brokers == "" {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}
	if c.Kafka.Topic == "" {
		return fmt.Errorf("KAFKA_TOPIC is required")
	}
	return nil
}

// ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ

func getEnv(key, defaultValue string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultValue
}

// getRequiredEnv возвращает значение переменной или пустую строку; наличие проверяет validate.
// Используется для обязательных переменных, например DATABASE_URL.
func getRequiredEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		// Не используем log.Fatal здесь - вернём ошибку из validate()
		return ""
	}
	return v
}

func getInt(key string, defaultValue int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return defaultValue
}

func getBool(key string, defaultValue bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return defaultValue
}

func getDuration(key string, defaultValue time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return defaultValue
}
