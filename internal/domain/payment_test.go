// Модульные тесты доменной логики.
// Не требуют ни Kafka, ни PostgreSQL - чистая бизнес-логика.
// Запускай: go test ./internal/domain/... -v

package domain_test

import (
	"strings"
	"testing"

	"payment-system/internal/domain"
)

// ВАЛИДАЦИЯ

func TestCreatePaymentRequest_Validate(t *testing.T) {
	tests := []struct {
		name    string
		req     domain.CreatePaymentRequest
		wantErr string // пустая строка = ошибки не ожидаем
	}{
		{
			name: "valid request",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "550e8400-e29b-41d4-a716-446655440000",
				Amount:         10000,
				Currency:       domain.CurrencyRUB,
				Source:         "card_visa_4242",
				Destination:    "merchant_coffee",
			},
			wantErr: "",
		},
		{
			name: "missing idempotency key",
			req: domain.CreatePaymentRequest{
				Amount:      10000,
				Currency:    domain.CurrencyRUB,
				Source:      "card",
				Destination: "merchant",
			},
			wantErr: "idempotency_key is required",
		},
		{
			name: "zero amount",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         0,
				Currency:       domain.CurrencyRUB,
				Source:         "card",
				Destination:    "merchant",
			},
			wantErr: "amount must be positive",
		},
		{
			name: "negative amount",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         -100,
				Currency:       domain.CurrencyRUB,
				Source:         "card",
				Destination:    "merchant",
			},
			wantErr: "amount must be positive",
		},
		{
			name: "amount exceeds max",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         100_000_001,
				Currency:       domain.CurrencyRUB,
				Source:         "card",
				Destination:    "merchant",
			},
			wantErr: "amount exceeds maximum limit",
		},
		{
			name: "missing currency",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         1000,
				Source:         "card",
				Destination:    "merchant",
			},
			wantErr: "currency is required",
		},
		{
			name: "missing source",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         1000,
				Currency:       domain.CurrencyRUB,
				Destination:    "merchant",
			},
			wantErr: "source is required",
		},
		{
			name: "missing destination",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         1000,
				Currency:       domain.CurrencyRUB,
				Source:         "card",
			},
			wantErr: "destination is required",
		},
		{
			name: "source equals destination",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         1000,
				Currency:       domain.CurrencyRUB,
				Source:         "same_account",
				Destination:    "same_account",
			},
			wantErr: "source and destination must be different",
		},
		{
			name: "idempotency key too long",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: strings.Repeat("x", 256),
				Amount:         1000,
				Currency:       domain.CurrencyRUB,
				Source:         "card",
				Destination:    "merchant",
			},
			wantErr: "idempotency_key must be <= 255 characters",
		},
		{
			name: "max valid amount",
			req: domain.CreatePaymentRequest{
				IdempotencyKey: "key-1",
				Amount:         100_000_000, // Ровно 100 000 000 копеек = 1 000 000 рублей.
				Currency:       domain.CurrencyRUB,
				Source:         "card",
				Destination:    "merchant",
			},
			wantErr: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.req.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
			} else {
				if err == nil {
					t.Errorf("expected error containing %q, got nil", tt.wantErr)
				} else if !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("expected error containing %q, got %q", tt.wantErr, err.Error())
				}
			}
		})
	}
}

// СОЗДАНИЕ ПЛАТЕЖА

func TestNewPayment(t *testing.T) {
	req := domain.CreatePaymentRequest{
		IdempotencyKey: "test-key-123",
		Amount:         50000,
		Currency:       domain.CurrencyRUB,
		Source:         "card_4242",
		Destination:    "merchant_abc",
		Metadata:       map[string]string{"order_id": "ord_001"},
	}

	payment := domain.NewPayment(req)

	// ID должен быть сгенерирован
	if payment.ID.String() == "" || payment.ID.String() == "00000000-0000-0000-0000-000000000000" {
		t.Error("payment ID should be generated")
	}

	// Статус должен быть pending при создании
	if payment.Status != domain.StatusPending {
		t.Errorf("expected status %s, got %s", domain.StatusPending, payment.Status)
	}

	// Данные должны совпадать
	if payment.Amount != req.Amount {
		t.Errorf("expected amount %d, got %d", req.Amount, payment.Amount)
	}
	if payment.Currency != req.Currency {
		t.Errorf("expected currency %s, got %s", req.Currency, payment.Currency)
	}
	if payment.IdempotencyKey != req.IdempotencyKey {
		t.Errorf("expected key %s, got %s", req.IdempotencyKey, payment.IdempotencyKey)
	}
	if payment.Metadata["order_id"] != "ord_001" {
		t.Errorf("metadata not preserved")
	}

	// Поля времени создания и обновления должны быть заполнены
	if payment.CreatedAt.IsZero() {
		t.Error("CreatedAt should be set")
	}
	if payment.UpdatedAt.IsZero() {
		t.Error("UpdatedAt should be set")
	}
}

// ПЕРЕХОДЫ СТАТУСОВ

func TestPaymentStatus_Values(t *testing.T) {
	// Проверяем что строковые значения статусов не изменились
	// Это важно - они хранятся в БД как строки
	tests := map[domain.PaymentStatus]string{
		domain.StatusPending:    "pending",
		domain.StatusProcessing: "processing",
		domain.StatusCompleted:  "completed",
		domain.StatusFailed:     "failed",
		domain.StatusDuplicate:  "duplicate",
	}

	for status, expected := range tests {
		if string(status) != expected {
			t.Errorf("status %v: expected string %q, got %q", status, expected, string(status))
		}
	}
}

// АРИФМЕТИКА СУММ В КОПЕЙКАХ

func TestAmount_Kopecks(t *testing.T) {
	// Проверяем арифметику целых сумм: 1 рубль = 100 копеек.
	const oneRuble domain.Amount = 100
	const tenRubles domain.Amount = 1000
	const oneHundredRubles domain.Amount = 10000

	if tenRubles != oneRuble*10 {
		t.Error("amount arithmetic should work")
	}

	// При умножении сумма остаётся целым числом копеек.
	if oneHundredRubles != tenRubles*10 {
		t.Errorf("expected 10000 kopecks, got %d", tenRubles*10)
	}
}
