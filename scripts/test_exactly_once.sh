#!/usr/bin/env bash

# Базовые проверки HTTP-идемпотентности; они не доказывают гарантии шлюза и восстановления после сбоев.
# Запускай после docker compose up.

set -euo pipefail

API_URL="${API_URL:-http://localhost:8080}"
DB_URL="${DATABASE_URL:-postgres://payments:payments@localhost:5433/payments?sslmode=disable}"

# Цвета для вывода
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

log_info()    { echo -e "${BLUE}[INFO]${NC} $*"; }
log_success() { echo -e "${GREEN}[OK]${NC} $*"; }
log_warning() { echo -e "${YELLOW}[WARN]${NC} $*"; }
log_error()   { echo -e "${RED}[FAIL]${NC} $*"; exit 1; }

# ============================================================
# ТЕСТ 1: Базовое создание платежа
# ============================================================
test_basic_payment() {
    log_info "=== Тест 1: Базовое создание платежа ==="

    local KEY
    KEY=$(uuidgen)

    local RESPONSE
    RESPONSE=$(curl -s -w "\n%{http_code}" -X POST "$API_URL/payments" \
        -H "Content-Type: application/json" \
        -H "Idempotency-Key: $KEY" \
        -d '{
            "amount": 10000,
            "currency": "RUB",
            "source": "card_visa_4242",
            "destination": "merchant_coffee_shop",
            "metadata": {"order_id": "order_001", "test": "true"}
        }')

    local HTTP_CODE
    HTTP_CODE=$(echo "$RESPONSE" | tail -1)
    local BODY
    BODY=$(echo "$RESPONSE" | head -1)

    if [ "$HTTP_CODE" = "201" ]; then
        log_success "Платёж создан: $(echo $BODY | python3 -m json.tool 2>/dev/null || echo $BODY)"
    else
        log_error "Ожидали HTTP 201, получили $HTTP_CODE"
        exit 1
    fi
}

# ============================================================
# ТЕСТ 2: Idempotency - повторные запросы с тем же ключом
# ============================================================
test_idempotency() {
    log_info "=== Тест 2: Idempotency Key дедупликация ==="

    local KEY
    KEY=$(uuidgen)
    local PAYMENT_ID=""

    log_info "Отправляем 5 одинаковых запросов с ключом $KEY"

    for i in {1..5}; do
        local RESPONSE
        RESPONSE=$(curl -s -w "\n%{http_code}" -X POST "$API_URL/payments" \
            -H "Content-Type: application/json" \
            -H "Idempotency-Key: $KEY" \
            -d '{"amount": 5000, "currency": "RUB", "source": "card_1", "destination": "merchant_1"}')

        local HTTP_CODE
        HTTP_CODE=$(echo "$RESPONSE" | tail -1)
        local BODY
        BODY=$(echo "$RESPONSE" | head -1)
        local ID
        ID=$(echo "$BODY" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('id',''))" 2>/dev/null || echo "")

        if [ "$i" = "1" ]; then
            PAYMENT_ID="$ID"
            if [ "$HTTP_CODE" = "201" ]; then
                log_success "Запрос 1: создан (201), payment_id=$ID"
            else
                log_error "Запрос 1: ожидали 201, получили $HTTP_CODE"
            fi
        else
            if [ "$HTTP_CODE" = "201" ] && [ "$ID" = "$PAYMENT_ID" ]; then
                log_success "Запрос $i: кешированный ответ (201), тот же payment_id=$ID ✓"
            else
                log_error "Запрос $i: ожидали 201 с payment_id=$PAYMENT_ID, получили $HTTP_CODE id=$ID"
            fi
        fi
    done

    # Проверяем в БД - должна быть ровно 1 запись
    log_info "Проверяем в PostgreSQL..."
    local COUNT
    COUNT=$(psql "$DB_URL" -t -c "SELECT COUNT(*) FROM payments WHERE idempotency_key = '$KEY';" 2>/dev/null | tr -d ' ')

    if [ "$COUNT" = "1" ]; then
        log_success "В БД ровно 1 запись (не $((5)) дубликатов) ✓"
    else
        log_error "В БД $COUNT записей, ожидали 1!"
    fi
}

# ============================================================
# ТЕСТ 3: Concurrent requests с тем же ключом
# ============================================================
test_concurrent_idempotency() {
    log_info "=== Тест 3: Concurrent requests с одним ключом ==="

    local KEY
    KEY=$(uuidgen)
    local capture_dir
    capture_dir=$(mktemp -d)

    trap 'rm -rf -- "$capture_dir"' EXIT
    log_info "Отправляем 10 параллельных запросов с ключом $KEY"

    # Запускаем 10 запросов параллельно
    for i in {1..10}; do
        (curl -s -o "$capture_dir/response_$i.json" \
             -w "%{http_code}" \
             -X POST "$API_URL/payments" \
             -H "Content-Type: application/json" \
             -H "Idempotency-Key: $KEY" \
             -d '{"amount": 2500, "currency": "RUB", "source": "card_2", "destination": "merchant_2"}' \
             > "$capture_dir/code_$i.txt") &
    done

    wait

    # Проверяем результаты
    local CREATED_COUNT=0
    local CACHED_COUNT=0
    local ERROR_COUNT=0

    for i in {1..10}; do
        local CODE
        CODE=$(cat "$capture_dir/code_$i.txt" 2>/dev/null || echo "0")
        case "$CODE" in
            201) CREATED_COUNT=$((CREATED_COUNT + 1)) ;;
            200) CACHED_COUNT=$((CACHED_COUNT + 1)) ;;
            409) ERROR_COUNT=$((ERROR_COUNT + 1)) ;; # Одинаковые данные должны успешно возвращать исходный ответ.
            *)   ERROR_COUNT=$((ERROR_COUNT + 1)) ;;
        esac
    done

    log_info "Результаты: created=$CREATED_COUNT cached=$CACHED_COUNT errors=$ERROR_COUNT"

    # В БД должна быть ровно 1 запись
    sleep 1 # Даём время на обработку
    local COUNT
    COUNT=$(psql "$DB_URL" -t -c "SELECT COUNT(*) FROM payments WHERE idempotency_key = '$KEY';" 2>/dev/null | tr -d ' ')

    if [ "$COUNT" = "1" ] && [ "$ERROR_COUNT" = "0" ]; then
        log_success "Concurrent test прошёл: 1 платёж в БД ✓"
    else
        log_error "Concurrent test: $COUNT записей в БД, $ERROR_COUNT ошибок"
    fi

    rm -rf -- "$capture_dir"
    trap - EXIT
}

# ============================================================
# ТЕСТ 4: Валидация входных данных
# ============================================================
test_validation() {
    log_info "=== Тест 4: Валидация ==="

    # Без Idempotency-Key
    local CODE
    CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$API_URL/payments" \
        -H "Content-Type: application/json" \
        -d '{"amount": 1000, "currency": "RUB", "source": "a", "destination": "b"}')
    [ "$CODE" = "400" ] && log_success "Без Idempotency-Key: 400 ✓" || log_error "Ожидали 400, получили $CODE"

    # Отрицательная сумма
    CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$API_URL/payments" \
        -H "Content-Type: application/json" \
        -H "Idempotency-Key: $(uuidgen)" \
        -d '{"amount": -100, "currency": "RUB", "source": "a", "destination": "b"}')
    [ "$CODE" = "400" ] && log_success "Отрицательная сумма: 400 ✓" || log_error "Ожидали 400, получили $CODE"

    # Источник совпадает с получателем: source == destination.
    CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$API_URL/payments" \
        -H "Content-Type: application/json" \
        -H "Idempotency-Key: $(uuidgen)" \
        -d '{"amount": 100, "currency": "RUB", "source": "same", "destination": "same"}')
    [ "$CODE" = "400" ] && log_success "source == destination: 400 ✓" || log_error "Ожидали 400, получили $CODE"
}

# ============================================================
# ТЕСТ 5: Статистика из БД
# ============================================================
test_show_stats() {
    log_info "=== Статистика платежей ==="

    psql "$DB_URL" -c "
SELECT
    currency, status,
    COUNT(*) as count,
    SUM(amount) / 100.0 as total_rub,
    AVG(EXTRACT(EPOCH FROM (processed_at - created_at))) as avg_processing_sec
FROM payments
GROUP BY currency, status
ORDER BY count DESC;
" 2>/dev/null || log_warning "Не удалось подключиться к БД"

    psql "$DB_URL" -c "
SELECT
    topic, partition, offset_value, processed_at
FROM processed_kafka_offsets
ORDER BY partition;
" 2>/dev/null || true
}

# ============================================================
# ЗАПУСК ПРОВЕРОК
# ============================================================
main() {
    echo ""
    echo "╔══════════════════════════════════════════╗"
    echo "║   HTTP Idempotency Smoke Checks         ║"
    echo "╚══════════════════════════════════════════╝"
    echo ""

    # Проверяем доступность API
    log_info "Проверяем доступность API..."
    if ! curl -sf "$API_URL/health" > /dev/null; then
        log_error "API недоступен: $API_URL"
        log_info "Запусти: docker compose -f docker/docker-compose.yml up -d"
        log_info "Запусти: go run ./cmd/api/main.go"
        exit 1
    fi
    log_success "API доступен"

    echo ""
    test_basic_payment
    echo ""
    test_idempotency
    echo ""
    test_concurrent_idempotency
    echo ""
    test_validation
    echo ""
    test_show_stats

    echo ""
    echo "════════════════════════════════════════════"
    log_success "Все тесты завершены!"
    echo ""
    log_info "Kafka UI:  http://localhost:8090"
    log_info "Grafana:   http://localhost:3000 (admin/admin)"
    log_info "Prometheus: http://localhost:9090"
}

main "$@"
