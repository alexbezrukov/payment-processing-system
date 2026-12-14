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

// ПЛАТЁЖ — центральная сущность системы

// PaymentStatus описывает жизненный цикл платежа.
// Важно: статус движется вперёд, никогда назад.
// После completed можно выполнить отдельную операцию возврата; здесь она не реализована.
type PaymentStatus string

const (
	// StatusPending - платёж создан, ожидает обработки в Kafka
	StatusPending PaymentStatus = "pending"

	// StatusProcessing - consumer начал обработку
	StatusProcessing PaymentStatus = "processing"

	// StatusCompleted - платёж успешно проведён
	StatusCompleted PaymentStatus = "completed"

	// StatusFailed - платёж отклонён (недостаточно средств, карта заблокирована, и т. п.)
	StatusFailed PaymentStatus = "failed"

	// StatusDuplicate — устаревшее значение схемы, не этап жизненного цикла платежа.
	// Повторный HTTP-запрос получает исходный ответ без создания нового платежа.
	StatusDuplicate PaymentStatus = "duplicate"
)

// Currency — код валюты по ISO 4217. В этом примере используется только RUB — российский рубль.
type Currency string

const CurrencyRUB Currency = "RUB"

// Amount — сумма в копейках, представленная целым числом int64.
// Один рубль равен 100 копейкам: 10000 копеек = 100 рублей, 100 копеек = 1 рубль.
// Не используем float64 для хранения суммы, чтобы избежать ошибок двоичного округления.
type Amount int64

// Payment - основная бизнес-сущность.
type Payment struct {
	// ID - внутренний идентификатор, генерируется нами
	ID uuid.UUID `json:"id" db:"id"`

	// IdempotencyKey - ключ от клиента. Уникальный индекс в БД.
	// Клиент генерирует UUID v4 и ПОВТОРЯЕТ его при ретраях.
	// Ключ позволяет распознать повтор операции; настоящий шлюз тоже должен защищать списания от повторов.
	IdempotencyKey string `json:"idempotency_key" db:"idempotency_key"`

	// Amount — сумма в копейках. Например, 1000 копеек = 10 рублей.
	Amount Amount `json:"amount" db:"amount"`

	Currency Currency `json:"currency" db:"currency"`

	// Source — идентификатор источника средств: карты, банковского счёта или кошелька.
	Source string `json:"source" db:"source"`

	// Destination — идентификатор получателя: продавца или счёта.
	Destination string `json:"destination" db:"destination"`

	Status PaymentStatus `json:"status" db:"status"`

	// Metadata — дополнительные данные, например order_id или user_id.
	// Хранится в формате JSONB в PostgreSQL
	Metadata map[string]string `json:"metadata,omitempty" db:"metadata"`

	// KafkaPartition и KafkaOffset — партиция и позиция обработанного сообщения Kafka.
	// Записываем КАКОЙ offset мы обработали вместе с платежом в ОДНОЙ транзакции.
	// Это гарантирует атомарность: либо оба записаны, либо ни один.
	KafkaPartition int32  `json:"-" db:"kafka_partition"`
	KafkaOffset    int64  `json:"-" db:"kafka_offset"`
	KafkaTopic     string `json:"-" db:"kafka_topic"`

	// ErrorMessage — причина отказа при статусе StatusFailed.
	ErrorMessage *string `json:"error_message,omitempty" db:"error_message"`

	CreatedAt   time.Time  `json:"created_at" db:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at" db:"updated_at"`
	ProcessedAt *time.Time `json:"processed_at,omitempty" db:"processed_at"`
}

// СОБЫТИЯ — сообщения в Kafka

// PaymentEvent — сообщение с копией данных платежа на момент создания события.
// Данные в сообщении помогают понять операцию без дополнительных сетевых обращений.
// В этом примере processor всё же сверяет их с записью в БД, чтобы использовать
// сохранённые сумму, ключ и статус платежа как источник достоверных данных.
type PaymentEvent struct {
	// EventID - уникальный ID события, не путать с PaymentID!
	// Один платёж может породить несколько событий (created, updated, и т. п.)
	EventID   uuid.UUID `json:"event_id"`
	EventType EventType `json:"event_type"`
	EventTime time.Time `json:"event_time"`

	// Version — версия схемы для обратной совместимости.
	// При изменении схемы требуется явно добавить поддержку новой версии в обработчик.
	Version int `json:"version"`

	// Payment — данные платежа.
	Payment Payment `json:"payment"`

	// TraceID — идентификатор распределённой трассы OpenTelemetry.
	TraceID string `json:"trace_id,omitempty"`
	SpanID  string `json:"span_id,omitempty"`
}

type EventType string

const (
	EventPaymentCreated   EventType = "payment.created"
	EventPaymentCompleted EventType = "payment.completed"
	EventPaymentFailed    EventType = "payment.failed"
)

// ИДЕМПОТЕНТНОСТЬ — защита от повторной операции

// IdempotencyRecord - запись в таблице idempotency_keys.
// Когда клиент делает запрос с тем же ключом, мы возвращаем
// этот закешированный ответ без повторной обработки.
type IdempotencyRecord struct {
	Key       string        `db:"key"`
	PaymentID uuid.UUID     `db:"payment_id"`
	Status    PaymentStatus `db:"status"`
	// Response - сериализованный HTTP ответ который мы вернули клиенту
	// При повторе сохраняется содержимое JSON; порядок полей после JSONB может отличаться.
	Response  []byte    `db:"response"`
	CreatedAt time.Time `db:"created_at"`
	// ExpiresAt ограничивает срок хранения кеша ответа; ключ в payments остаётся уникальным.
	ExpiresAt time.Time `db:"expires_at"`
}

// ProcessedOffset - запись о том, какой Kafka offset мы уже обработали.
// Это КРИТИЧЕСКИ важная таблица для exactly-once!
//
// Проблема: если processor упал после записи платежа, но до коммита offset в Kafka,
// при рестарте Kafka снова пришлёт это сообщение.
// Решение: записываем offset В ТОЙ ЖЕ PostgreSQL транзакции что и платёж.
// После перезапуска consumer читает с подтверждённой позиции Kafka и учитывает окончательный статус в БД.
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
	// Если ключ также указан в теле, API использует значение из заголовка.
	IdempotencyKey string `json:"idempotency_key"`

	Amount      Amount            `json:"amount"`
	Currency    Currency          `json:"currency"`
	Source      string            `json:"source"`
	Destination string            `json:"destination"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// Validate проверяет корректность запроса.
// Правила запроса проверяются в доменном слое; БД дополнительно применяет свои ограничения.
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
	if r.Amount > 100_000_000 { // Лимит: 100 000 000 копеек = 1 000 000 рублей.
		return errors.New("amount exceeds maximum limit")
	}
	if r.Currency == "" {
		return errors.New("currency is required")
	}
	if r.Currency != CurrencyRUB {
		return errors.New("currency must be RUB")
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
// ID генерируется здесь, не в БД - это удобно для распределённых систем.
// Если бы ID генерировала БД (SERIAL), мы бы не знали его до INSERT.
// С UUID v4 мы знаем ID заранее и можем использовать его как ключ сообщения Kafka.
func NewPayment(req CreatePaymentRequest) Payment {
	// PostgreSQL хранит время с точностью до микросекунд; сохраняем её и для повтора после истечения кеша.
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

// MatchesRequest запрещает использовать прежний ключ для другой операции.
// Отсутствующая metadata и пустой объект metadata считаются одинаковыми.
func (p Payment) MatchesRequest(req CreatePaymentRequest) bool {
	return p.IdempotencyKey == req.IdempotencyKey && p.Amount == req.Amount &&
		p.Currency == req.Currency && p.Source == req.Source &&
		p.Destination == req.Destination && maps.Equal(p.Metadata, req.Metadata)
}

// PaymentResponse используется в API и при сохранении кеша ответа в одной транзакции с платежом.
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
