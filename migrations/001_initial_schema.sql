-- Схема базы данных для exactly-once payment processing.

-- Расширения PostgreSQL
-- uuid-ossp: генерация UUID в PostgreSQL
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
-- pg_stat_statements: мониторинг медленных запросов
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";

-- PAYMENTS

-- Основная таблица платежей.
--
-- Дизайн-решения:
-- 1. id = UUID v4, генерируется в Go (не SERIAL).
--    Преимущества: знаем ID до INSERT, безопасно в distributed systems.
--    Недостатки: случайный UUID -> фрагментация B-tree индекса.
--    Альтернатива: UUID v7 (time-ordered) - лучше для индексов.
--
-- 2. amount = BIGINT в центах, не DECIMAL.
--    Всегда храни деньги как integer (наименьшие единицы валюты).
--
-- 3. metadata = JSONB, не JSON.
--    JSONB хранится в бинарном формате -> быстрее поиск.
--    JSON хранится как текст -> медленнее.
--    Для произвольных данных (order_id, user_id, etc.) - JSONB.
--
-- 4. kafka_partition + kafka_offset - для exactly-once tracking.
--    Вместе с таблицей processed_kafka_offsets обеспечивает
--    атомарность "обработал message" <-> "записал в БД".
CREATE TABLE payments (
    id                  UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),

    -- idempotency_key - уникальный ключ от клиента.
    -- UNIQUE INDEX обеспечивает что ON CONFLICT DO NOTHING работает атомарно.
    idempotency_key     VARCHAR(255) NOT NULL,

    -- amount в наименьших единицах валюты (центы для USD).
    -- 1000 = $10.00
    amount              BIGINT      NOT NULL CHECK (amount > 0),

    -- currency = ISO 4217 код (USD, EUR, RUB)
    currency            CHAR(3)     NOT NULL,

    source              VARCHAR(255) NOT NULL,
    destination         VARCHAR(255) NOT NULL CHECK (destination != source),

    -- status = enum через CHECK constraint.
    -- PostgreSQL ENUM тоже вариант, но CHECK проще изменить без ALTER TYPE.
    status              VARCHAR(20) NOT NULL
                        DEFAULT 'pending'
                        CHECK (status IN ('pending', 'processing', 'completed', 'failed', 'duplicate')),

    -- metadata - произвольные данные в JSONB
    metadata            JSONB       NOT NULL DEFAULT '{}',

    -- Kafka tracking - для exactly-once
    kafka_topic         VARCHAR(255),
    kafka_partition     INTEGER,
    kafka_offset        BIGINT,

    error_message       TEXT,

    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at        TIMESTAMPTZ,

    CONSTRAINT uq_payments_idempotency_key UNIQUE (idempotency_key)
);

-- Индексы на payments:

-- Основной поиск по ID - PRIMARY KEY уже создаёт индекс.

-- Поиск по статусу для мониторинга и обработки pending платежей.
-- Partial index: только не завершённые - не индексируем миллионы completed.
-- Это значительно уменьшает размер индекса.
CREATE INDEX idx_payments_status ON payments (status)
    WHERE status IN ('pending', 'processing');

-- Поиск платежей одного источника (карты, кошелька)
CREATE INDEX idx_payments_source ON payments (source, created_at DESC);

-- Поиск платежей одного получателя (merchant)
CREATE INDEX idx_payments_destination ON payments (destination, created_at DESC);

-- Составной индекс для мониторинга pending платежей
CREATE INDEX idx_payments_created_status ON payments (created_at DESC, status);

-- Индекс для поиска по Kafka offset (для восстановления после сбоя)
CREATE INDEX idx_payments_kafka ON payments (kafka_topic, kafka_partition, kafka_offset)
    WHERE kafka_topic IS NOT NULL;

-- Комментарии к таблице и колонкам (появятся в pg_description)
COMMENT ON TABLE payments IS 'Основная таблица платежей с поддержкой exactly-once обработки';
COMMENT ON COLUMN payments.amount IS 'Сумма в наименьших единицах валюты (центы для USD). 1000 = $10.00';
COMMENT ON COLUMN payments.idempotency_key IS 'Уникальный ключ от клиента для предотвращения дублирования';
COMMENT ON COLUMN payments.kafka_offset IS 'Kafka offset обработанного сообщения, хранится для exactly-once гарантий';

-- IDEMPOTENCY KEYS

-- Таблица для кеширования ответов по idempotency key.
--
-- Зачем отдельная таблица если idempotency_key уже в payments?
-- 1. Хранит сериализованный HTTP ответ - при повторном запросе
--    повторяем исходный JSON-ответ (статус HTTP 201 фиксирован в API).
-- 2. expires_at limits only the response cache. The UNIQUE key in payments
--    permanently prevents reuse, even if this cache row is deleted.
-- 3. Быстрая проверка в начале обработки без JOIN с payments.
CREATE TABLE idempotency_keys (
    -- Сам ключ - UUID или любая строка ≤ 255 символов
    key             VARCHAR(255)    PRIMARY KEY,

    -- Связанный платёж
    payment_id      UUID            NOT NULL REFERENCES payments(id) ON DELETE CASCADE,

    status          VARCHAR(20)     NOT NULL DEFAULT 'pending',

    -- Сериализованный JSON ответ который мы вернули клиенту.
    -- При повторном запросе с тем же ключом возвращаем этот кеш.
    -- Written atomically with the new payment, before its transaction commits.
    response        JSONB,

    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    -- Response cache lives for 24 hours; an existing payment key remains reserved.
    -- Это защищает от бесконечного роста таблицы.
    expires_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW() + INTERVAL '24 hours'
);

-- Индекс для очистки истёкших ключей.
-- Задача cron/pg_cron: DELETE FROM idempotency_keys WHERE expires_at < NOW()
--
-- ВАЖНО: нельзя писать WHERE expires_at < NOW() в predicate индекса -
-- NOW() не IMMUTABLE, PostgreSQL запретит это с ошибкой:
--   "functions in index predicate must be marked IMMUTABLE"
--
-- Правильно: индекс по всему столбцу. PostgreSQL сам применит его
-- при запросах вида WHERE expires_at < NOW() через index scan.
CREATE INDEX idx_idempotency_keys_expires ON idempotency_keys (expires_at);

COMMENT ON TABLE idempotency_keys IS
    'Кеш ответов на 24 часа. Уникальность ключа сохраняется в payments.';
COMMENT ON COLUMN idempotency_keys.response IS
    'Сериализованный HTTP ответ. При повторном запросе возвращается без повторной обработки.';

-- PROCESSED KAFKA OFFSETS

-- Таблица для exactly-once tracking на уровне Kafka.
--
-- КРИТИЧЕСКИ ВАЖНАЯ таблица!
--
-- Стандартная проблема:
--   Consumer прочитал сообщение -> обработал -> записал в payments ✓
--   Но не успел закоммитить offset в Kafka -> упал
--   При рестарте - Kafka снова присылает то же сообщение
--   Idempotency key в payments защищает - но только для тех сообщений
--   которые несут idempotency_key от клиента.
--   Внутренние события (retry events, etc.) могут не иметь уникального ключа.
--
-- Решение: записываем processed offset В ТОЙ ЖЕ транзакции что и платёж.
-- Если транзакция откатится - offset тоже не запишется.
-- Атомарность гарантирует: "платёж записан" ↔ "offset помечен обработанным".
--
-- При рестарте consumer: проверяем offset в этой таблице.
-- Если offset уже есть - пропускаем (уже обработано).
CREATE TABLE processed_kafka_offsets (
    topic           VARCHAR(255)    NOT NULL,
    partition       INTEGER         NOT NULL,

    -- Последний обработанный offset для данного topic+partition.
    -- Не храним все offset'ы - только последний обработанный.
    -- This is safe only when the application finishes messages in partition order
    -- and never advances past a failed message.
    offset_value    BIGINT          NOT NULL,

    processed_at    TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    PRIMARY KEY (topic, partition)
);

COMMENT ON TABLE processed_kafka_offsets IS
    'Последние обработанные Kafka offsets для exactly-once гарантий. '
    'Обновляется атомарно вместе с платежом в одной PostgreSQL транзакции.';

-- OUTBOX EVENTS (Outbox Pattern)

-- Outbox Pattern - решение проблемы dual write.
--
-- ПРОБЛЕМА DUAL WRITE:
--   Нам нужно сделать две операции атомарно:
--   1. INSERT платёж в PostgreSQL
--   2. Publish событие в Kafka
--   Но PostgreSQL и Kafka - разные системы, нельзя сделать distributed transaction!
--
--   Варианты сбоя:
--   - INSERT прошёл, Kafka publish упал -> событие потеряно
--   - Kafka publish прошёл, INSERT упал -> событие без данных
--
-- РЕШЕНИЕ - Outbox Pattern:
--   1. INSERT платёж И INSERT в outbox_events в ОДНОЙ PostgreSQL транзакции
--   2. Отдельный процесс (Outbox Publisher) читает из outbox_events
--      и публикует в Kafka
--   3. После успешной публикации - помечаем outbox event как published
--
-- Гарантии:
--   - Платёж И событие записаны атомарно (одна PG транзакция)
--   - At-least-once доставка в Kafka (Outbox Publisher может ретраить)
--   - Дубликаты в Kafka обрабатываются идемпотентностью consumer
CREATE TABLE outbox_events (
    id              UUID            PRIMARY KEY DEFAULT uuid_generate_v4(),

    -- aggregate_type и aggregate_id - DDD термины.
    -- aggregate_type = "payment", aggregate_id = payment_id
    aggregate_type  VARCHAR(50)     NOT NULL,
    aggregate_id    UUID            NOT NULL,

    event_type      VARCHAR(100)    NOT NULL,

    -- payload = сериализованный PaymentEvent
    payload         JSONB           NOT NULL,

    -- Статус публикации
    status          VARCHAR(20)     NOT NULL
                    DEFAULT 'pending'
                    CHECK (status IN ('pending', 'published', 'failed')),

    -- Для retry логики
    retry_count     INTEGER         NOT NULL DEFAULT 0,
    last_error      TEXT,

    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ,

    -- Для эффективной выборки unpublished событий
    scheduled_for   TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Индекс для Outbox Publisher: выбирает неопубликованные события в порядке создания
CREATE INDEX idx_outbox_events_pending ON outbox_events (scheduled_for ASC)
    WHERE status = 'pending';

-- Cleanup index: удаляем старые опубликованные события
CREATE INDEX idx_outbox_events_cleanup ON outbox_events (published_at)
    WHERE status = 'published';

COMMENT ON TABLE outbox_events IS
    'Transactional Outbox Pattern. События пишутся сюда атомарно с платежом, '
    'затем публикуются в Kafka отдельным процессом.';

-- ФУНКЦИИ И ТРИГГЕРЫ

-- Триггер для автоматического обновления updated_at.
-- Альтернатива: обновлять в коде (более явно).
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER payments_updated_at
    BEFORE UPDATE ON payments
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at();

-- POSTGRES НАСТРОЙКИ ДЛЯ PRODUCTION

-- Эти настройки НЕ в SQL файле - устанавливаются в postgresql.conf.
-- Документируем здесь для справки.

-- max_connections = 200
--   Максимум соединений. Каждое ~5MB RAM.
--   Для высокой нагрузки используй PgBouncer (connection pooling).

-- wal_level = replica
--   Уровень WAL (Write-Ahead Log).
--   replica supports physical replication; logical decoding needs logical.
--   'logical' нужен для Outbox Pattern через CDC (Debezium).

-- synchronous_commit = on
--   Ждём записи WAL на диск перед ACK клиенту.
--   'on' = максимальная надёжность, чуть медленнее.
--   'off' = быстрее но риск потери последних транзакций при краше.
--   Для платежей всегда 'on'.

-- checkpoint_completion_target = 0.9
--   Размазываем запись чекпоинта по времени для равномерной нагрузки.

-- random_page_cost = 1.1 (для SSD)
--   По умолчанию 4 (для HDD). На SSD случайный доступ дешевле.
--   Снижение до 1.1 заставляет планировщик чаще использовать index scan.

-- work_mem = 64MB
--   Память для операций сортировки и хэширования.
--   Устанавливай = total_ram / (max_connections * 2).
