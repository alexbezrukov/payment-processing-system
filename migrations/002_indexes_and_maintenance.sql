-- Дополнительные индексы и задачи обслуживания.
-- Применять после 001_initial_schema.sql.

-- ИНДЕКСЫ ДЛЯ МОНИТОРИНГА И АНАЛИТИКИ

-- BRIN индекс для created_at - очень маленький, эффективен для
-- временны́х рядов где физический порядок строк ≈ временно́му порядку.
-- Подходит для запросов по диапазону: "все платежи за последний час".
-- BRIN намного меньше обычного B-tree (в 100+ раз).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_payments_created_brin
    ON payments USING BRIN (created_at)
    WITH (pages_per_range = 128);

-- ПАРТИЦИОНИРОВАНИЕ ОЧЕНЬ БОЛЬШИХ ТАБЛИЦ

-- При 10M+ платежей в месяц рассмотри партиционирование по месяцам.
-- Это позволяет:
--   - Быстро удалять старые данные (DROP PARTITION вместо DELETE)
--   - Отсечение ненужных партиций: запросы за "этот месяц" не сканируют исторические данные
--
-- Пример (раскомментировать при необходимости):
-- CREATE TABLE payments_2024_01 PARTITION OF payments
--     FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

-- АВТОМАТИЧЕСКАЯ ОЧИСТКА (pg_cron)

-- pg_cron - расширение для cron-задач внутри PostgreSQL.
-- Установка: CREATE EXTENSION pg_cron;
-- Нужно добавить в shared_preload_libraries = 'pg_cron'

-- Удалять истёкшие записи кеша идемпотентности каждый час
-- SELECT cron.schedule(
--     'cleanup-idempotency-keys',
--     '0 * * * *',
--     $$DELETE FROM idempotency_keys WHERE expires_at < NOW() - INTERVAL '1 hour'$$
-- );

-- Удалять опубликованные события outbox старше 7 дней
-- SELECT cron.schedule(
--     'cleanup-outbox-events',
--     '0 2 * * *',
--     $$DELETE FROM outbox_events
--       WHERE status = 'published' AND published_at < NOW() - INTERVAL '7 days'$$
-- );

-- НАСТРОЙКИ VACUUM ДЛЯ ЧАСТО ОБНОВЛЯЕМЫХ ТАБЛИЦ

-- Для таблиц с частыми UPDATE (payments меняет status) -
-- autovacuum должен работать чаще чтобы не накапливать устаревшие версии строк.
ALTER TABLE payments SET (
    autovacuum_vacuum_scale_factor = 0.01,   -- vacuumим при 1% устаревших версий строк (vs 20% по умолчанию)
    autovacuum_analyze_scale_factor = 0.005, -- analyzuem при 0.5% (vs 10% по умолчанию)
    autovacuum_vacuum_cost_delay = 2         -- быстрее vacuum (2ms вместо 20 мс по умолчанию)
);

-- idempotency_keys - много INSERT и DELETE (истечение)
ALTER TABLE idempotency_keys SET (
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_analyze_scale_factor = 0.02
);

-- МОНИТОРИНГ ЗАПРОСОВ

-- Топ медленных запросов (если включен pg_stat_statements):
-- SELECT
--     round(total_exec_time::numeric, 2) AS total_ms,
--     round(mean_exec_time::numeric, 2) AS mean_ms,
--     calls,
--     round(stddev_exec_time::numeric, 2) AS stddev_ms,
--     left(query, 80) AS query
-- FROM pg_stat_statements
-- WHERE mean_exec_time > 10  -- медленнее 10ms
-- ORDER BY mean_exec_time DESC
-- LIMIT 20;

-- Использование индексов:
-- SELECT
--     schemaname,
--     tablename,
--     indexname,
--     idx_scan AS scans,
--     pg_size_pretty(pg_relation_size(indexrelid)) AS size
-- FROM pg_stat_user_indexes
-- ORDER BY idx_scan DESC;

-- Размер таблиц:
-- SELECT
--     relname AS table,
--     pg_size_pretty(pg_total_relation_size(oid)) AS total_size,
--     pg_size_pretty(pg_relation_size(oid)) AS data_size,
--     pg_size_pretty(pg_total_relation_size(oid) - pg_relation_size(oid)) AS index_size
-- FROM pg_class
-- WHERE relkind = 'r' AND relname LIKE 'payment%'
-- ORDER BY pg_total_relation_size(oid) DESC;
