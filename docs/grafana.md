# Grafana - Настройка и использование

## Быстрый старт

```bash
make up
# Открыть http://localhost:3000
# Login: admin / admin
```

Всё настраивается **автоматически** через provisioning — никаких ручных шагов не нужно.

## Что настроено автоматически

### Datasource
`docker/grafana/provisioning/datasources/prometheus.yml` — Grafana при старте
подключается к Prometheus на `http://prometheus:9090`. Не нужно добавлять вручную.

### Дашборды
`docker/grafana/provisioning/dashboards/dashboards.yml` — Grafana сканирует
`docker/grafana/dashboards/` и загружает все `*.json` файлы в папку "Payment System".

## Дашборды

### 1. Payment System — Exactly-Once
Главный дашборд. Открывается первым по умолчанию.

```
Строка 1: 6 stat-панелей (быстрый обзор)
  💳 Created/sec   ✅ Completed/sec   ❌ Failed/sec
  🛡 Duplicates    ⏱ Kafka Lag       🔄 Pending

Строка 2: Throughput graph + Latency p50/p95/p99

Строка 3: Lag по партициям + Exactly-Once Health %

Строка 4: Heatmap latency распределения (полоса = нормально, разброс = проблема)

Строка 5: Volume по валютам + Error breakdown + Сводная таблица
```

**Что смотреть в первую очередь:**
- `Duplicates Blocked` > 0 при нагрузке = exactly-once работает
- `Kafka Lag` близко к 0 = processor успевает
- Latency heatmap = узкая полоса на 10-50ms = хорошо

### 2. Kafka — Cluster Health
Фокус на Kafka: lag по партициям, produce vs consume rate, динамика отставания.

**Ключевой график — "Produce vs Consume Rate":**
- Линии параллельны = система справляется
- Produce выше Consume = lag растёт
- Consume выше Produce = догоняет после инцидента

## Алерты

Prometheus rules в `docker/prometheus-rules.yml` автоматически загружаются.

Просмотр: http://localhost:9090/alerts

| Алерт | Условие | Severity |
|-------|---------|----------|
| ExactlyOnceViolation | Processor обрабатывает > 101% от created | critical |
| KafkaConsumerLagCritical | lag > 10 000 сообщений | critical |
| PaymentProcessorDown | lag растёт, consume rate = 0 | critical |
| KafkaConsumerLagGrowing | lag > 1 000 сообщений | warning |
| HighPaymentFailureRate | failure rate > 5% | warning |
| HighProcessingLatency | p99 > 2 секунды | warning |

Для отправки алертов в Slack/PagerDuty — добавить Alertmanager:
```yaml
# в docker-compose.yml:
alertmanager:
  image: prom/alertmanager
  volumes:
    - ./alertmanager.yml:/etc/alertmanager/alertmanager.yml
```

## Ручная отладка PromQL

Открой http://localhost:9090/graph и проверь:

```promql
# Все созданные платежи
sum(payments_created_total)

# Rate за последние 5 минут
rate(payments_created_total[5m])

# p99 latency
histogram_quantile(0.99, sum(rate(payment_processing_duration_seconds_bucket[5m])) by (le))

# Доля дубликатов (должна быть > 0 при нагрузке)
sum(rate(payments_duplicates_blocked_total[5m]))
/
sum(rate(payments_created_total[5m]))

# Consumer lag
kafka_consumer_lag

# Failure rate
sum(rate(payments_failed_total[5m])) / sum(rate(payments_created_total[5m]))
```

## Добавить свою панель

1. Открой дашборд → кнопка "+" → "Add panel"
2. В поле Query введи PromQL выражение
3. Выбери тип визуализации (Timeseries, Stat, Table, etc.)
4. Save dashboard

После сохранения Grafana обновит JSON в памяти.
Чтобы зафиксировать в файл: Dashboard Settings → JSON Model → скопировать в `dashboards/*.json`.

## Как работает Provisioning (теория)

```
docker compose up
       ↓
Grafana стартует
       ↓
Читает /etc/grafana/provisioning/datasources/*.yml
       → Создаёт/обновляет datasources
       ↓
Читает /etc/grafana/provisioning/dashboards/*.yml
       → Находит path: /var/lib/grafana/dashboards
       ↓
Сканирует *.json в этой папке
       → Загружает дашборды в БД Grafana
       ↓
Каждые updateIntervalSeconds=30 проверяет изменения
       → Автоматически применяет обновлённые JSON
```

Это означает что можно редактировать JSON файлы напрямую
и через 30 секунд изменения появятся в Grafana — без рестарта.
