# Exactly-Once Deep Dive - Полное руководство

## Оглавление

1. [Почему это сложно](#почему-это-сложно)
2. [Три уровня защиты](#три-уровня-защиты)
3. [Kafka Idempotent Producer - разбор](#kafka-idempotent-producer)
4. [Kafka Transactions - разбор](#kafka-transactions)
5. [PostgreSQL Idempotency - разбор](#postgresql-idempotency)
6. [Outbox Pattern - зачем нужен](#outbox-pattern)
7. [Distributed Transactions - почему не используем 2PC](#distributed-transactions)
8. [Тестирование exactly-once](#тестирование)
9. [Что может пойти не так](#что-может-пойти-не-так)
10. [Метрики и алерты](#метрики-и-алерты)

---

## Почему это сложно

Exactly-once в distributed systems сложно по фундаментальной причине:
**сеть ненадёжна и не существует способа отличить "запрос не дошёл" от "ответ не вернулся"**.

```
Producer  ──-> [????] ───>  Broker
         ↑                      ↓
      timeout              записал message
         ↑                      ↓
      retry! ──────>  [дубликат или нет?]
```

Producer не знает что произошло за `[????]`. Он ретраит.
Без idempotence - дубликат в топике.

---

## Три уровня защиты

### Уровень 1: Kafka Producer Idempotence

**Что защищает:** дубликаты из-за ретраев producer между producer и брокером.

**Как работает:**
```
Producer получает Producer ID (PID) при старте.
Каждое сообщение: (PID=42, Seq=0), (PID=42, Seq=1), (PID=42, Seq=2) ...

Broker сохраняет: last_seq[PID][Partition] = 1
Приходит (PID=42, Seq=1) снова -> брокер видит что уже видел -> игнорирует.
Producer получает "успешный" ACK.
```

**Ограничение:** PID меняется при рестарте producer. Cross-session дубликаты возможны.

**Конфигурация:**
```
enable.idempotence=true
# Автоматически устанавливает:
# acks=all
# retries=INT_MAX  
# max.in.flight.requests.per.connection=5
```

### Уровень 2: Kafka Transactions

**Что защищает:** атомарность produce + commit offset в паттернах read-process-write.

**Сценарий без транзакций:**
```
Consumer:
  1. Read offset=100 (payment event)
  2. Process -> INSERT в PostgreSQL
  3. Publish processed event в другой топик
  4. CommitOffset(100) <- CRASH!

Рестарт:
  5. Read offset=100 снова (не закоммичен)
  6. Process → INSERT -> ON CONFLICT -> ok (idempotency key спасает)
  7. Publish processed event -> ДУБЛИКАТ в топике!
```

**С транзакциями:**
```
Producer:
  1. BeginTransaction
  2. Produce(processed_event) <- не видно consumers с read_committed
  3. SendOffsetsToTransaction([offset=100]) <- атомарно коммитит offset
  4. CommitTransaction <- теперь оба visible

CRASH на шаге 2 или 3:
  5. Рестарт, новый producer с тем же transactional.id
  6. InitTransactions() -> брокер abort'ит незакоммиченную транзакцию
  7. Consumer с read_committed никогда не видел processed_event
  8. Offset 100 не закоммичен -> повторная обработка
```

**Конфигурация producer:**
```
transactional.id=processor-{partition}-{hostname}
# ВАЖНО: уникальный для каждого экземпляра процессора
```

**Конфигурация consumer:**
```
isolation.level=read_committed
# Видим только закоммиченные транзакции
```

### Уровень 3: PostgreSQL Idempotency Keys

**Что защищает:** дубликаты из-за ретраев клиента и повторной обработки сообщений.

**Паттерн:**
```sql
-- НЕПРАВИЛЬНО (race condition):
SELECT id FROM payments WHERE idempotency_key = $1;
-- Другой запрос вставляет здесь
INSERT INTO payments ...;  -- дубликат!

-- ПРАВИЛЬНО (атомарно):
INSERT INTO payments (idempotency_key, ...)
VALUES ($1, ...)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING id;
-- Если RETURNING пустой -> конфликт -> ключ уже существует
```

**Также:** записываем processed Kafka offset в ТОЙ ЖЕ транзакции:
```go
tx.Exec("INSERT INTO payments ...")
tx.Exec("INSERT INTO processed_kafka_offsets (topic, partition, offset_value) ...")
tx.Commit()
// Атомарно: либо оба записаны, либо ни один
```

---

## Kafka Idempotent Producer

### Sequence Numbers

```
┌─────────────────────────────────────────────┐
│ Producer (PID=42)                           │
│                                             │
│  message A: seq=0 ─────────────────────→   │
│  message B: seq=1 ─────────────→           │
│  message C: seq=2 ────────────────→        │
│                                             │
│  seq_counter = 3                            │
└─────────────────────────────────────────────┘
              ↓
┌─────────────────────────────────────────────┐
│ Broker (Partition 0)                        │
│                                             │
│  last_seq[PID=42] = 2                       │
│                                             │
│  Получает seq=2 снова:                      │
│  2 <= last_seq[42] → DUPLICATE → игнор      │
│                                             │
│  Получает seq=4 вместо 3:                   │
│  4 > last_seq[42]+1 → GAP → ошибка!        │
└─────────────────────────────────────────────┘
```

### Out-of-Order Prevention

Зачем `max.in.flight.requests.per.connection=5`?

Без idempotence: если 5 in-flight и batch 1 упал,
ретрай batch 1 придёт ПОСЛЕ batch 2-5 -> нарушение порядка.

С idempotence: брокер использует sequence numbers чтобы переупорядочить
батчи от одного PID. Max 5 in-flight - это предел до которого
брокер может буферизовать и переупорядочить.

---

## Kafka Transactions

### Transaction Coordinator

Kafka держит специальный internal топик `__transaction_state`.
Transaction Coordinator - один из брокеров который управляет транзакциями.
Выбирается по hash(transactional.id) % num_partitions_of_transaction_state.

```
Producer                Transaction          Data
(PID=42, TID=proc-1)    Coordinator          Broker
     │                       │                  │
     │─── FindCoordinator ──→│                  │
     │←── Coordinator=broker2│                  │
     │                       │                  │
     │─── InitProducerID ───→│                  │
     │←── PID=42, Epoch=5 ──│                  │
     │                       │                  │
     │─── BeginTransaction ─→│ (записывает BEGIN)│
     │                       │                  │
     │─── Produce(msgs) ─────────────────────→  │
     │←── ACK ───────────────────────────────── │
     │                       │                  │
     │─── AddPartitions ────→│ (записывает partition список)
     │                       │                  │
     │─── SendOffsets ──────→│ (записывает offsets)
     │                       │                  │
     │─── CommitTransaction →│ (записывает COMMITTED)
     │                       │                  │
     │                       │─── Commit ──────→│ (помечает msgs как committed)
```

### Zombie Fencing

Что если два producer с одним transactional.id активны одновременно?

```
Старый producer (PID=42, Epoch=4):
  BeginTransaction...
  [CRASH]

Новый producer (PID=42, Epoch=5):
  InitTransactions()
  → Coordinator видит незавершённую транзакцию от Epoch=4
  → Abort транзакции Epoch=4
  → PID=42, Epoch=5 активен

Старый producer восстанавливается:
  Пытается Produce()
  → Broker: Epoch=4 < current=5 → FENCED! → ошибка
  → Старый producer должен умереть
```

Epoch монотонно возрастает - старые producer'ы с меньшим epoch "fenced out".

---

## PostgreSQL Idempotency

### Уровни изоляции транзакций

PostgreSQL поддерживает 4 уровня:

| Уровень | Dirty Read | Non-Repeatable Read | Phantom Read |
|---------|-----------|---------------------|--------------|
| **READ COMMITTED** (default) | нет | возможен | возможен |
| REPEATABLE READ | нет | нет | нет |
| SERIALIZABLE | нет | нет | нет |

Для нашего случая достаточен **READ COMMITTED** потому что:
- `ON CONFLICT DO NOTHING` атомарен
- Мы не читаем данные которые должны быть консистентны между операциями

Если бы мы делали "read-modify-write" (читаем баланс -> уменьшаем) - нужен SERIALIZABLE.

### MVCC (Multi-Version Concurrency Control)

PostgreSQL не блокирует строки при чтении. Вместо этого каждая транзакция
видит "снимок" данных на момент начала транзакции.

```
Транзакция T1 (начата в момент t=100):
  - Видит все данные закоммиченные до t=100
  - Не видит незакоммиченные данные T2

Транзакция T2 (начата в момент t=101):
  - Видит все данные закоммиченные до t=101 (включая T1 если закоммичена)

Это позволяет параллельные reads без блокировок.
```

### Почему ON CONFLICT безопаснее SELECT + INSERT

```sql
-- RACE CONDITION:
-- Thread A:
SELECT id FROM idempotency_keys WHERE key = 'abc';  -- не нашли
-- Thread B:
SELECT id FROM idempotency_keys WHERE key = 'abc';  -- не нашли
-- Thread A:
INSERT INTO idempotency_keys (key, ...) VALUES ('abc', ...);  -- успех
-- Thread B:
INSERT INTO idempotency_keys (key, ...) VALUES ('abc', ...);  -- ДУБЛИКАТ!

-- АТОМАРНО:
-- Thread A:
INSERT INTO idempotency_keys (key, ...) 
VALUES ('abc', ...) ON CONFLICT (key) DO NOTHING RETURNING id;
-- Returns: row

-- Thread B (одновременно):
INSERT INTO idempotency_keys (key, ...) 
VALUES ('abc', ...) ON CONFLICT (key) DO NOTHING RETURNING id;
-- Returns: empty (conflict detected atomically)
```

PostgreSQL использует row-level locking при INSERT для обнаружения конфликтов.
ON CONFLICT обрабатывается атомарно в рамках одного statement.

---

## Outbox Pattern

### Проблема Dual Write

```
Сервис должен сделать АТОМАРНО:
  1. INSERT payment в PostgreSQL
  2. Publish event в Kafka

Но это РАЗНЫЕ системы!
Нет стандартного distributed transaction между ними.

Варианты сбоя:
  Case A: PostgreSQL OK, Kafka fail → событие потеряно навсегда
  Case B: Kafka OK, PostgreSQL fail → событие без данных, inconsistency
```

### Решение

```
┌─────────────────────────────────────────┐
│ ОДНА PostgreSQL транзакция:             │
│                                         │
│  INSERT INTO payments (...)             │
│  INSERT INTO outbox_events (...)        │
│                                         │
│  COMMIT  ← атомарно!                    │
└─────────────────────────────────────────┘
              ↓
┌─────────────────────────────────────────┐
│ Outbox Publisher (отдельный процесс):   │
│                                         │
│  LOOP:                                  │
│    SELECT * FROM outbox_events          │
│    WHERE status = 'pending'             │
│    ORDER BY created_at                  │
│    FOR UPDATE SKIP LOCKED               │
│    LIMIT 100                            │
│                                         │
│    → Publish в Kafka (at-least-once)   │
│    → UPDATE outbox_events               │
│        SET status = 'published'         │
│                                         │
│  Retry при ошибке Kafka (exponential)  │
└─────────────────────────────────────────┘
```

**FOR UPDATE SKIP LOCKED** - критически важно для нескольких publisher instances:
- `FOR UPDATE` блокирует строки для обновления
- `SKIP LOCKED` пропускает уже заблокированные строки
- Позволяет нескольким publisher'ам работать параллельно без конкуренции

### Outbox через CDC (Change Data Capture)

Более продвинутый вариант: не используем SELECT polling,
а читаем из PostgreSQL WAL через Debezium -> публикуем в Kafka.

```
PostgreSQL WAL ──→ Debezium ──→ Kafka
(изменения в реальном времени)

Преимущества:
  - Нет polling overhead
  - Меньше latency (WAL vs SELECT polling)
  - Работает даже если outbox_events не используется (любые таблицы)

Требует:
  wal_level=logical в postgresql.conf
  Debezium connector
```

---

## Distributed Transactions - почему не используем 2PC

### Two-Phase Commit (2PC)

```
Coordinator (наш сервис):
  Phase 1 (Prepare):
    → PostgreSQL: "можешь закоммитить?"
    ← "ДА"
    → Kafka: "можешь закоммитить?"
    ← "ДА"
  
  Phase 2 (Commit):
    → PostgreSQL: "COMMIT"
    → Kafka: "COMMIT"
```

### Почему 2PC плохо для нас

1. **Блокирующий протокол**: если Coordinator упал после Phase 1,
   PostgreSQL и Kafka заблокированы до восстановления Coordinator.

2. **Латентность**: минимум 2 network round-trips + disk sync на каждой стороне.

3. **Kafka не поддерживает XA transactions** с внешними системами.

4. **Доступность**: если один участник недоступен - вся система стоит.
   В distributed systems предпочитаем eventual consistency.

### Что используем вместо

**Saga Pattern** + **Idempotency** + **Outbox**:

```
1. Записываем в PostgreSQL (одна надёжная транзакция)
2. Outbox Publisher публикует в Kafka (at-least-once)
3. Consumer обрабатывает идемпотентно (exactly-once via idempotency keys)

Consistency eventual: payment сначала pending, через ~100ms completed.
Availability высокая: каждый шаг независим.
```

---

## Тестирование

### Тест 1: Idempotency Key дедупликация

```bash
# Генерируем один ключ
KEY=$(uuidgen)

# Отправляем 10 одинаковых запросов
for i in {1..10}; do
  curl -s -X POST http://localhost:8080/payments \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: $KEY" \
    -d '{"amount": 1000, "currency": "USD", "source": "card_1", "destination": "merchant_1"}'
  echo
done

# Проверяем в БД - должно быть ровно 1 запись
psql $DATABASE_URL -c "SELECT COUNT(*) FROM payments WHERE idempotency_key = '$KEY';"
# Результат: 1
```

### Тест 2: Consumer перезапуск

```bash
# Запускаем processor
go run ./cmd/processor/main.go &
PID=$!

# Создаём платёж
curl -X POST http://localhost:8080/payments ...

# Убиваем processor после обработки но до коммита offset
# (в тесте: добавляем sleep + kill в processor)
kill -9 $PID

# Запускаем снова
go run ./cmd/processor/main.go &

# Проверяем - платёж обработан ровно один раз
psql $DATABASE_URL -c "SELECT status, count(*) FROM payments GROUP BY status;"
```

### Тест 3: Kafka брокер падает

```bash
# Останавливаем один брокер (у нас RF=3, min.insync.replicas=2 - всё ок)
docker stop kafka1

# Создаём платёжи - должны работать
curl -X POST http://localhost:8080/payments ...

# Проверяем consumer lag в Kafka UI: http://localhost:8090
# Lag должен быть 0 после обработки

# Поднимаем брокер
docker start kafka1
```

### Тест 4: PostgreSQL транзакция rollback

```go
// В тесте имитируем ошибку после INSERT payment но до INSERT offset
// Результат: оба не записаны (атомарный rollback)
// При ретрае: оба записываются
```

---

## Что может пойти не так

### 1. Consumer Lag растёт

**Симптом:** Kafka UI показывает растущий lag в consumer group.
**Причина:** processor работает медленнее чем API создаёт платежи.
**Решение:**
- Увеличить количество partitions топика (partitions = max параллелизм)
- Увеличить количество consumer instances (= количество partitions)
- Оптимизировать PostgreSQL (connection pooling, индексы)

### 2. Idempotency Keys таблица растёт

**Симптом:** таблица idempotency_keys занимает много места.
**Причина:** ключи не удаляются.
**Решение:** настроить pg_cron для очистки:
```sql
-- Удалять истёкшие ключи каждый час
SELECT cron.schedule('cleanup-idempotency', '0 * * * *', 
  'DELETE FROM idempotency_keys WHERE expires_at < NOW()');
```

### 3. Транзакция Producer застряла

**Симптом:** consumer с isolation.level=read_committed не получает новые сообщения.
**Причина:** незакоммиченная транзакция блокирует чтение.
**Решение:** мониторить `transaction.timeout.ms`, настроить алерт.

### 4. Processed Offsets отстают

**Симптом:** при рестарте consumer обрабатывает уже обработанные сообщения.
**Причина:** записанный offset в БД отстаёт от реального.
**Решение:** убедиться что `ProcessPaymentWithOffset` вызывается для каждого сообщения.

---

## Метрики и алерты

### Ключевые метрики

```
# Consumer lag - главная метрика здоровья
kafka_consumer_group_lag{group="payment-processor-v1", topic="payments"}

# Количество дубликатов (должно быть ~0)
payments_duplicate_total

# Latency обработки платежа (end-to-end)
payment_processing_duration_seconds

# Количество failed платежей
payments_failed_total

# Kafka producer error rate
kafka_producer_error_rate

# PostgreSQL connection pool usage
pg_pool_connections_used / pg_pool_connections_max
```

### Алерты (Prometheus AlertManager)

```yaml
groups:
  - name: payments
    rules:
      # Критический: consumer lag > 1000 сообщений
      - alert: ConsumerLagHigh
        expr: kafka_consumer_group_lag > 1000
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Payment processor is falling behind"

      # Предупреждение: дубликаты обнаружены
      - alert: DuplicatePaymentsDetected
        expr: rate(payments_duplicate_total[5m]) > 0.01
        labels:
          severity: warning
        annotations:
          summary: "Duplicate payment attempts detected"

      # Критический: processor не обрабатывает сообщения
      - alert: PaymentProcessorDown
        expr: kafka_consumer_group_lag > 0 and rate(payments_processed_total[5m]) == 0
        for: 2m
        labels:
          severity: critical
```
