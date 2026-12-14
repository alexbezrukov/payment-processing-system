// Интеграционные тесты exactly-once гарантий.
//
// Проверяют РЕАЛЬНОЕ поведение системы с настоящей PostgreSQL.
// Запускать ПОСЛЕ docker compose up:
//
//	go test ./internal/postgres/... -tags=integration -v -timeout=60s

//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"payment-system/internal/domain"
	"payment-system/internal/postgres"
)

var testDSN = func() string {
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		return dsn
	}
	return "postgres://payments:payments@localhost:5433/payments?sslmode=disable"
}()

// TestIdempotencyKey_PreventsDuplication - 100 параллельных запросов с одним ключом
// должны создать ровно 1 запись в БД.
func TestIdempotencyKey_PreventsDuplication(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	repo, err := postgres.NewRepository(testDSN, logger)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}

	key := uuid.New().String()
	const n = 100

	var successCount, dupCount int64
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			payment := domain.NewPayment(domain.CreatePaymentRequest{
				IdempotencyKey: key,
				Amount:         domain.Amount(1000 + idx),
				Currency:       domain.CurrencyRUB,
				Source:         fmt.Sprintf("card_%d", idx),
				Destination:    "merchant_test",
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			if err := repo.InsertPaymentWithOutbox(ctx, payment, domain.PaymentEvent{
				EventID: uuid.New(), EventType: domain.EventPaymentCreated,
				EventTime: time.Now().UTC(), Version: 1, Payment: payment,
			}); err != nil {
				if err == postgres.ErrDuplicateIdempotencyKey {
					atomic.AddInt64(&dupCount, 1)
				} else {
					t.Errorf("unexpected error: %v", err)
				}
			} else {
				atomic.AddInt64(&successCount, 1)
			}
		}(i)
	}
	wg.Wait()

	t.Logf("success=%d duplicates_blocked=%d", successCount, dupCount)

	if successCount != 1 {
		t.Errorf("expected exactly 1 successful insert, got %d", successCount)
	}
	if dupCount != n-1 {
		t.Errorf("expected %d duplicates blocked, got %d", n-1, dupCount)
	}

	// Финальная проверка в БД
	var count int
	err = repo.DB().QueryRowContext(
		context.Background(),
		"SELECT COUNT(*) FROM payments WHERE idempotency_key = $1",
		key,
	).Scan(&count)
	if err != nil {
		t.Fatalf("count query: %v", err)
	}
	if count != 1 {
		t.Errorf("DB has %d records for key, expected 1", count)
	}
}

// TestKafkaOffset_ExactlyOnce - обработка одного Kafka offset дважды
// (симуляция рестарта consumer) должна создать ровно 1 запись.
func TestKafkaOffset_ExactlyOnce(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	repo, err := postgres.NewRepository(testDSN, logger)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}

	payment := domain.Payment{
		ID:             uuid.New(),
		IdempotencyKey: uuid.New().String(),
		Amount:         5000,
		Currency:       domain.CurrencyRUB,
		Source:         "card_test",
		Destination:    "merchant_test",
		Status:         domain.StatusPending,
		KafkaTopic:     "payments-test-" + uuid.New().String(),
		KafkaPartition: 0,
		KafkaOffset:    999, // фиксированный offset для теста
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
	}
	ctx := context.Background()

	// API создаёт платёж до того, как processor получает событие.
	if err := repo.InsertPaymentWithOutbox(ctx, payment, domain.PaymentEvent{
		EventID: uuid.New(), EventType: domain.EventPaymentCreated,
		EventTime: time.Now().UTC(), Version: 1, Payment: payment,
	}); err != nil {
		t.Fatalf("create payment: %v", err)
	}
	if err := repo.UpdatePaymentStatus(ctx, payment.ID, domain.StatusPending, domain.StatusProcessing, nil); err != nil {
		t.Fatalf("start payment: %v", err)
	}
	payment.Status = domain.StatusCompleted

	// Окончательный результат и offset сохраняются одной транзакцией.
	if err := repo.ProcessPaymentWithOffset(ctx, payment); err != nil {
		t.Fatalf("first processing: %v", err)
	}

	// Вторая обработка - симуляция рестарта consumer
	// ProcessPaymentWithOffset видит offset в processed_kafka_offsets -> пропускает
	if err := repo.ProcessPaymentWithOffset(ctx, payment); err != nil {
		t.Fatalf("second processing: %v", err)
	}

	// В БД должна быть ровно 1 запись
	var count int
	if err := repo.DB().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM payments WHERE idempotency_key = $1",
		payment.IdempotencyKey,
	).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Errorf("expected 1 payment in DB, got %d (duplicate on consumer restart!)", count)
	}

	// Offset должен быть записан
	var storedOffset int64
	if err := repo.DB().QueryRowContext(ctx,
		"SELECT offset_value FROM processed_kafka_offsets WHERE topic=$1 AND partition=$2",
		payment.KafkaTopic, payment.KafkaPartition,
	).Scan(&storedOffset); err != nil {
		t.Fatalf("offset not recorded in DB: %v", err)
	}
	if storedOffset != payment.KafkaOffset {
		t.Errorf("stored offset %d != expected %d", storedOffset, payment.KafkaOffset)
	}
}

// TestOutbox_AtomicPaymentAndEvent - платёж и outbox event записываются
// атомарно: либо оба, либо ни одного.
func TestOutbox_AtomicPaymentAndEvent(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	repo, err := postgres.NewRepository(testDSN, logger)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}

	key := uuid.New().String()
	payment := domain.NewPayment(domain.CreatePaymentRequest{
		IdempotencyKey: key,
		Amount:         7500,
		Currency:       domain.CurrencyRUB,
		Source:         "card_outbox_test",
		Destination:    "merchant_outbox",
	})
	event := domain.PaymentEvent{
		EventID:   uuid.New(),
		EventType: domain.EventPaymentCreated,
		EventTime: time.Now().UTC(),
		Version:   1,
		Payment:   payment,
	}

	ctx := context.Background()
	if err := repo.InsertPaymentWithOutbox(ctx, payment, event); err != nil {
		t.Fatalf("InsertPaymentWithOutbox: %v", err)
	}

	// Проверяем запись платежа
	var pCount int
	if err := repo.DB().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM payments WHERE idempotency_key = $1", key,
	).Scan(&pCount); err != nil {
		t.Fatalf("payment count: %v", err)
	}
	if pCount != 1 {
		t.Errorf("expected 1 payment, got %d", pCount)
	}

	// Проверяем событие outbox
	var oCount int
	if err := repo.DB().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1", payment.ID,
	).Scan(&oCount); err != nil {
		t.Fatalf("outbox count: %v", err)
	}
	if oCount != 1 {
		t.Errorf("expected 1 outbox event, got %d", oCount)
	}
}

// TestUpdatePaymentStatus_CAS - CAS (Compare-And-Swap) обновление статуса:
// только если текущий статус совпадает с ожидаемым.
func TestUpdatePaymentStatus_CAS(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	repo, err := postgres.NewRepository(testDSN, logger)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}

	payment := domain.NewPayment(domain.CreatePaymentRequest{
		IdempotencyKey: uuid.New().String(),
		Amount:         3000,
		Currency:       domain.CurrencyRUB,
		Source:         "card_cas",
		Destination:    "merchant_cas",
	})

	ctx := context.Background()
	if err := repo.InsertPaymentWithOutbox(ctx, payment, domain.PaymentEvent{
		EventID: uuid.New(), EventType: domain.EventPaymentCreated,
		EventTime: time.Now().UTC(), Version: 1, Payment: payment,
	}); err != nil {
		t.Fatalf("create: %v", err)
	}

	// pending → processing: должно сработать
	if err := repo.UpdatePaymentStatus(ctx,
		payment.ID, domain.StatusPending, domain.StatusProcessing, nil,
	); err != nil {
		t.Errorf("pending→processing failed: %v", err)
	}

	// pending → processing снова: должно вернуть ошибку (уже processing)
	if err := repo.UpdatePaymentStatus(ctx,
		payment.ID, domain.StatusPending, domain.StatusProcessing, nil,
	); err == nil {
		t.Error("expected error on second pending→processing, got nil")
	}

	// processing → completed: должно сработать
	if err := repo.UpdatePaymentStatus(ctx,
		payment.ID, domain.StatusProcessing, domain.StatusCompleted, nil,
	); err != nil {
		t.Errorf("processing→completed failed: %v", err)
	}

	// Проверяем финальный статус
	stored, err := repo.GetPayment(ctx, payment.ID)
	if err != nil {
		t.Fatalf("get payment: %v", err)
	}
	if stored.Status != domain.StatusCompleted {
		t.Errorf("expected completed, got %s", stored.Status)
	}
}

// BenchmarkIdempotencyCheck - скорость проверки idempotency key.
// Эта операция на каждый входящий запрос - должна быть быстрой.
func BenchmarkIdempotencyCheck(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	repo, err := postgres.NewRepository(testDSN, logger)
	if err != nil {
		b.Fatalf("connect: %v", err)
	}

	ctx := context.Background()

	// Создаём 100 ключей заранее
	keys := make([]string, 100)
	for i := range keys {
		key := uuid.New().String()
		keys[i] = key
		p := domain.NewPayment(domain.CreatePaymentRequest{
			IdempotencyKey: key,
			Amount:         1000,
			Currency:       domain.CurrencyRUB,
			Source:         fmt.Sprintf("card_%d", i),
			Destination:    "merchant",
		})
		_ = repo.InsertPaymentWithOutbox(ctx, p, domain.PaymentEvent{
			EventID: uuid.New(), EventType: domain.EventPaymentCreated,
			EventTime: time.Now().UTC(), Version: 1, Payment: p,
		})
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, err := repo.GetIdempotencyRecord(ctx, keys[i%len(keys)])
			if err != nil {
				b.Errorf("unexpected error: %v", err)
			}
			i++
		}
	})
}
