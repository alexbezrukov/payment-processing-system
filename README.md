# Payment Processing System - Exactly-Once Semantics

Production-ready система обработки платежей, демонстрирующая **exactly-once** гарантии с использованием Apache Kafka и PostgreSQL.

## Зачем это важно

В финансовых системах дублирование транзакций = реальные деньги потеряны или списаны дважды.

Обычные подходы (at-least-once) не подходят. Нам нужны гарантии:

| Гарантия          | Что означает                              | Риск                          |
|-------------------|-------------------------------------------|-------------------------------|
| at-most-once      | Сообщение может потеряться                | Пропущенные платежи           |
| at-least-once     | Сообщение придёт, но может дублироваться  | Двойное списание              |
| **exactly-once**  | Сообщение обработается ровно один раз     | Требует дополнительной логики |

## Архитектура

```
Client ──idempotency_key──▶ Payment API (Go)
                                │
                    ┌───────────▼────────────┐
                    │  Kafka Topic: payments  │
                    │  3 partitions, RF=3     │
                    │  enable.idempotence=true│
                    └───────────┬────────────┘
                                │
                    ┌───────────▼────────────┐
                    │  Payment Processor (Go) │
                    │  Transactional consumer │
                    │  Outbox Pattern         │
                    └─────┬─────────┬────────┘
                          │         │
              ┌───────────▼─┐   ┌───▼──────────────┐
              │  PostgreSQL  │   │  Dead Letter Queue│
              │  payments    │   │  (failed 3x)     │
              │  idempotency │   └──────────────────┘
              │  offsets     │
              └─────────────┘
```

## Три уровня защиты от дубликатов

### Уровень 1: Kafka Producer Idempotence
```
enable.idempotence=true
acks=all
retries=MAX_INT
max.in.flight.requests.per.connection=5
```
Kafka присваивает каждому producer sequence number. Если брокер получает дубликат
(producer ретраинул после таймаута), он молча игнорирует его.

**Защищает от:** сетевых сбоев между producer и брокером.

### Уровень 2: Kafka Transactions
```go
producer.BeginTransaction()
// ... produce messages
producer.SendOffsetsToTransaction(offsets, consumerGroupMetadata)
producer.CommitTransaction()
```
Атомарная операция: consume + produce происходят вместе или не происходят вовсе.
Consumer с `isolation.level=read_committed` видит только закоммиченные сообщения.

**Защищает от:** сбоев между consume и produce в consumer-to-consumer пайплайнах.

### Уровень 3: Idempotency Key в PostgreSQL
```sql
INSERT INTO idempotency_keys (key, payment_id, status, response)
VALUES ($1, $2, $3, $4)
ON CONFLICT (key) DO NOTHING
RETURNING *;
```
Каждый платёж несёт `idempotency_key` (UUID v4 от клиента).
Перед обработкой - проверяем в БД. Если уже есть - возвращаем кешированный результат.

**Защищает от:** ретраев клиента, дубликатов от consumer.

## Быстрый старт

```bash
# Поднять инфраструктуру
docker compose -f docker/docker-compose.yml up -d

# Запустить API
go run ./cmd/api/main.go

# Запустить Processor (в другом терминале)
go run ./cmd/processor/main.go

# Тест: создать платёж
curl -X POST http://localhost:8080/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"amount": 10000, "currency": "USD", "source": "card_visa", "destination": "merchant_123"}'

# Повторить тот же запрос с тем же Idempotency-Key — получим тот же результат без дублирования
```

## Ключевые концепции для изучения

1. **Kafka Idempotent Producer** — `kafka/producer.go`
2. **Kafka Transactions** — `kafka/transactional_producer.go`
3. **Consumer Offset Management** — `kafka/consumer.go`
4. **Idempotency Keys в PostgreSQL** — `postgres/repository.go`
5. **Outbox Pattern** — `postgres/outbox.go`
6. **Two-Phase Commit (2PC) alternative** — см. `docs/exactly-once-deep-dive.md`
