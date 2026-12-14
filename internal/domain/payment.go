// Здесь описана бизнес-логика без привязки к Kafka или PostgreSQL.
// Это позволяет тестировать логику независимо от инфраструктуры.

package domain

import (
	"errors"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"
)

// PAYMENT - центральная сущность системы

// PaymentStatus описывает жизненный цикл платежа.
// Важно: статус ONLY движется вперёд, никогда назад.
// completed -> refunded - отдельная транзакция возврата.
type PaymentStatus string

const (
	// StatusPending - платёж создан, ожидает обработки в Kafka
	StatusPending PaymentStatus = "pending"

	// StatusProcessing - consumer начал обработку
	StatusProcessing PaymentStatus = "processing"

	// StatusCompleted - платёж успешно проведён
	StatusCompleted PaymentStatus = "completed"

	// StatusFailed - платёж отклонён (недостаточно средств, карта заблокирована, etc.)
	StatusFailed PaymentStatus = "failed"

	// StatusDuplicate is a legacy schema value, not a payment lifecycle state.
	// A duplicate HTTP request replays the original response instead.
	StatusDuplicate PaymentStatus = "duplicate"
)

// Currency - ISO 4217 код валюты.
type Currency string

const (
	CurrencyUSD Currency = "USD"
	CurrencyEUR Currency = "EUR"
	CurrencyRUB Currency = "RUB"
)

// Amount - сумма в наименьших единицах валюты (центы для USD).
// НИКОГДА не используй float64 для денег!
// 10000 = $100.00, 100 = $1.00
// Это стандартная практика в Stripe, PayPal, и всех банковских API.
type Amount int64

// Payment - основная бизнес-сущность.
type Payment struct {
	// ID - внутренний идентификатор, генерируется нами
	ID uuid.UUID `json:"id" db:"id"`

	// IdempotencyKey - ключ от клиента. Уникальный индекс в БД.
	// Клиент генерирует UUID v4 и ПОВТОРЯЕТ его при ретраях.
	// Это главная защита от двойного списания.
	IdempotencyKey string `json:"idempotency_key" db:"idempotency_key"`

	// Amount - сумма в центах (для USD). Например: 1000 = $10.00
	Amount Amount `json:"amount" db:"amount"`

	Currency Currency `json:"currency" db:"currency"`

	// Source - откуда деньги: card_id, bank_account, wallet
	Source string `json:"source" db:"source"`

	// Destination - куда: merchant_id, account_id
	Destination string `json:"destination" db:"destination"`

	Status PaymentStatus `json:"status" db:"status"`

	// Metadata - произвольные данные (order_id, user_id, etc.)
	// Хранится как JSONB в PostgreSQL
	Metadata map[string]string `json:"metadata,omitempty" db:"metadata"`

	// KafkaPartition и KafkaOffset - для exactly-once tracking.
	// Записываем КАКОЙ offset мы обработали вместе с платежом в ОДНОЙ транзакции.
	// Это гарантирует атомарность: либо оба записаны, либо ни один.
	KafkaPartition int32  `json:"-" db:"kafka_partition"`
	KafkaOffset    int64  `json:"-" db:"kafka_offset"`
	KafkaTopic     string `json:"-" db:"kafka_topic"`

	// ErrorMessage - причина failure, если StatusFailed
	ErrorMessage *string `json:"error_message,omitempty" db:"error_message"`

	CreatedAt   time.Time  `json:"created_at" db:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at" db:"updated_at"`
	ProcessedAt *time.Time `json:"processed_at,omitempty" db:"processed_at"`
}

// KAFKA EVENTS - сообщения в Kafka

// PaymentEvent - это то, что мы кладём в Kafka топик.
// Важный принцип: event содержит ВСЕ данные нужные для обработки.
// Consumer не должен делать дополнительные запросы чтобы понять что делать.
//
// Паттерн называется "Event-Carried State Transfer" - противоположность
// "Event Notification" где в event только ID и надо идти за данными.
type PaymentEvent struct {
	// EventID - уникальный ID события, не путать с PaymentID!
	// Один платёж может породить несколько событий (created, updated, etc.)
	EventID   uuid.UUID `json:"event_id"`
	EventType EventType `json:"event_type"`
	EventTime time.Time `json:"event_time"`

	// Version - версия схемы для backward compatibility
	// При изменении структуры увеличиваем версию и обрабатываем оба варианта
	Version int `json:"version"`

	// Payload - данные платежа
	Payment Payment `json:"payment"`

	// TraceID - для distributed tracing (OpenTelemetry)
	TraceID string `json:"trace_id,omitempty"`
	SpanID  string `json:"span_id,omitempty"`
}

type EventType string

const (
	EventPaymentCreated   EventType = "payment.created"
	EventPaymentCompleted EventType = "payment.completed"
	EventPaymentFailed    EventType = "payment.failed"
)

// IDEMPOTENCY - механизм дедупликации

// IdempotencyRecord - запись в таблице idempotency_keys.
// Когда клиент делает запрос с тем же ключом, мы возвращаем
// этот закешированный ответ без повторной обработки.
type IdempotencyRecord struct {
	Key       string        `db:"key"`
	PaymentID uuid.UUID     `db:"payment_id"`
	Status    PaymentStatus `db:"status"`
	// Response - сериализованный HTTP ответ который мы вернули клиенту
	// При повторном запросе возвращаем ровно тот же ответ
	Response  []byte    `db:"response"`
	CreatedAt time.Time `db:"created_at"`
	// ExpiresAt limits the response cache; payments retain a permanent UNIQUE key.
	ExpiresAt time.Time `db:"expires_at"`
}

// ProcessedOffset - запись о том, какой Kafka offset мы уже обработали.
// Это КРИТИЧЕСКИ важная таблица для exactly-once!
//
// Проблема: если processor упал после записи платежа, но до коммита offset в Kafka,
// при рестарте Kafka снова пришлёт это сообщение.
// Решение: записываем offset В ТОЙ ЖЕ PostgreSQL транзакции что и платёж.
// The consumer restarts from Kafka commits and uses final database state to handle replay.
type ProcessedOffset struct {
	Topic     string    `db:"topic"`
	Partition int32     `db:"partition"`
	Offset    int64     `db:"offset_value"`
	UpdatedAt time.Time `db:"processed_at"`
}

// СОЗДАНИЕ И ВАЛИДАЦИЯ

// CreatePaymentRequest - входящий запрос от клиента.
type CreatePaymentRequest struct {
	// IdempotencyKey клиент передаёт в HTTP заголовке Idempotency-Key
	// или можно передавать в теле - зависит от вашего API дизайна
	IdempotencyKey string `json:"idempotency_key"`

	Amount      Amount            `json:"amount"`
	Currency    Currency          `json:"currency"`
	Source      string            `json:"source"`
	Destination string            `json:"destination"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// Validate проверяет корректность запроса.
// Валидация в доменном слое - не в HTTP handler и не в БД.
func (r *CreatePaymentRequest) Validate() error {
	if strings.TrimSpace(r.IdempotencyKey) == "" {
		return errors.New("idempotency_key is required")
	}
	if len(r.IdempotencyKey) > 255 {
		return errors.New("idempotency_key must be <= 255 characters")
	}
	if r.Amount <= 0 {
		return errors.New("amount must be positive")
	}
	if r.Amount > 100_000_000 { // $1,000,000 лимит
		return errors.New("amount exceeds maximum limit")
	}
	if r.Currency == "" {
		return errors.New("currency is required")
	}
	switch r.Currency {
	case CurrencyUSD, CurrencyEUR, CurrencyRUB:
	default:
		return errors.New("currency must be USD, EUR or RUB")
	}
	if len(r.Source) > 255 || len(r.Destination) > 255 {
		return errors.New("source and destination must be <= 255 characters")
	}
	if strings.TrimSpace(r.Source) == "" {
		return errors.New("source is required")
	}
	if strings.TrimSpace(r.Destination) == "" {
		return errors.New("destination is required")
	}
	// Нельзя платить самому себе
	if r.Source == r.Destination {
		return errors.New("source and destination must be different")
	}
	return nil
}

// NewPayment создаёт новый Payment из запроса.
// ID генерируется здесь, не в БД - это важно для distributed systems.
// Если бы ID генерировала БД (SERIAL), мы бы не знали его до INSERT.
// С UUID v4 мы знаем ID заранее и можем использовать его в Kafka message key.
func NewPayment(req CreatePaymentRequest) Payment {
	// PostgreSQL timestamps preserve microseconds; keep cache-expiry replay identical.
	now := time.Now().UTC().Truncate(time.Microsecond)
	return Payment{
		ID:             uuid.New(),
		IdempotencyKey: req.IdempotencyKey,
		Amount:         req.Amount,
		Currency:       req.Currency,
		Source:         req.Source,
		Destination:    req.Destination,
		Status:         StatusPending,
		Metadata:       req.Metadata,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
}

// MatchesRequest prevents reuse of a key for a different business operation.
// An omitted metadata object and an empty object have the same meaning.
func (p Payment) MatchesRequest(req CreatePaymentRequest) bool {
	return p.IdempotencyKey == req.IdempotencyKey && p.Amount == req.Amount &&
		p.Currency == req.Currency && p.Source == req.Source &&
		p.Destination == req.Destination && maps.Equal(p.Metadata, req.Metadata)
}

// PaymentResponse is shared by the API and its transactional response cache.
type PaymentResponse struct {
	ID             uuid.UUID  `json:"id"`
	IdempotencyKey string     `json:"idempotency_key"`
	Amount         int64      `json:"amount"`
	Currency       string     `json:"currency"`
	Status         string     `json:"status"`
	ErrorMessage   string     `json:"error_message,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	ProcessedAt    *time.Time `json:"processed_at,omitempty"`
}

func NewPaymentResponse(payment Payment) PaymentResponse {
	response := PaymentResponse{
		ID: payment.ID, IdempotencyKey: payment.IdempotencyKey,
		Amount: int64(payment.Amount), Currency: string(payment.Currency),
		Status: string(payment.Status), CreatedAt: payment.CreatedAt,
		ProcessedAt: payment.ProcessedAt,
	}
	if payment.ErrorMessage != nil {
		response.ErrorMessage = *payment.ErrorMessage
	}
	return response
}
