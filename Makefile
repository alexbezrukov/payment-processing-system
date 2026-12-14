.PHONY: help up down logs migrate test test-integration bench lint build run-api run-processor kafka-topics kafka-consume _wait-kafka

## Цвета для вывода
GREEN  := \033[0;32m
YELLOW := \033[1;33m
NC     := \033[0m

## Переменные
DB_URL        ?= postgres://payments:payments@localhost:5433/payments?sslmode=disable
KAFKA_BROKERS ?= localhost:9092

help: ## Показать справку
	@echo ""
	@echo "  Payment System — Exactly-Once"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  $(GREEN)%-22s$(NC) %s\n", $$1, $$2}'
	@echo ""

# ИНФРАСТРУКТУРА

up: ## Запустить инфраструктуру (Kafka + PostgreSQL + UI)
	@echo "$(GREEN)Starting infrastructure...$(NC)"
	docker compose -f docker/docker-compose.yml up -d
	@echo "$(GREEN)Waiting for Kafka to be ready...$(NC)"
	@$(MAKE) _wait-kafka
	@$(MAKE) kafka-topics
	@echo ""
	@echo "  Kafka UI:   http://localhost:8090"
	@echo "  Grafana:    http://localhost:3000  (admin/admin)"
	@echo "  Prometheus: http://localhost:9090"
	@echo "  PostgreSQL: localhost:5433"
	@echo ""

# Внутренняя цель: ждём пока kafka1 не будет готов принимать команды.
# Пробуем каждые 3 секунды, максимум 20 попыток (60 секунд).
_wait-kafka:
	@echo "$(YELLOW)Waiting for kafka1 broker...$(NC)"
	@for i in $$(seq 1 20); do \
		if docker exec kafka1 kafka-broker-api-versions \
			--bootstrap-server localhost:29092 >/dev/null 2>&1; then \
			echo "$(GREEN)Kafka is ready$(NC)"; \
			exit 0; \
		fi; \
		echo "  attempt $$i/20 — not ready yet, retrying in 3s..."; \
		sleep 3; \
	done; \
	echo "$(RED)Kafka did not become ready in time$(NC)"; \
	exit 1

down: ## Остановить инфраструктуру
	docker compose -f docker/docker-compose.yml down

down-volumes: ## Остановить и удалить все данные
	docker compose -f docker/docker-compose.yml down -v

logs: ## Логи инфраструктуры
	docker compose -f docker/docker-compose.yml logs -f --tail=50

logs-kafka: ## Логи Kafka брокеров
	docker compose -f docker/docker-compose.yml logs -f kafka1 kafka2 kafka3

# ─── KAFKA ───────────────────────────────────────────────────

kafka-topics: ## Создать Kafka топики с правильными настройками
	@echo "$(YELLOW)Creating Kafka topics...$(NC)"
	@docker exec kafka1 kafka-topics \
		--bootstrap-server localhost:29092 \
		--create --if-not-exists \
		--topic payments \
		--partitions 3 \
		--replication-factor 3 \
		--config min.insync.replicas=2 \
		--config retention.ms=604800000 \
		--config cleanup.policy=delete
	@docker exec kafka1 kafka-topics \
		--bootstrap-server localhost:29092 \
		--create --if-not-exists \
		--topic payments.dlq \
		--partitions 1 \
		--replication-factor 3 \
		--config retention.ms=2592000000
	@echo "$(GREEN)Topics created:$(NC)"
	@docker exec kafka1 kafka-topics \
		--bootstrap-server localhost:29092 \
		--list

kafka-describe: ## Детальная информация о топиках
	@docker exec kafka1 kafka-topics \
		--bootstrap-server localhost:29092 \
		--describe \
		--topic payments

kafka-consume: ## Читать сообщения из топика (Ctrl+C для выхода)
	@echo "$(YELLOW)Consuming from 'payments' topic...$(NC)"
	docker exec kafka1 kafka-console-consumer \
		--bootstrap-server localhost:29092 \
		--topic payments \
		--from-beginning \
		--property print.timestamp=true \
		--property print.partition=true \
		--property print.offset=true

kafka-lag: ## Показать consumer lag
	@docker exec kafka1 kafka-consumer-groups \
		--bootstrap-server localhost:29092 \
		--describe \
		--group payment-processor-v1 2>/dev/null || \
		echo "No consumer group found yet"

kafka-offsets: ## Показать offsets всех топиков
	@docker exec kafka1 kafka-consumer-groups \
		--bootstrap-server localhost:29092 \
		--list 2>/dev/null

# БАЗА ДАННЫХ

migrate: ## Применить начальную схему к пустой БД и дополнительные индексы
	@schema_exists=$$(psql "$(DB_URL)" -v ON_ERROR_STOP=1 -Atc "SELECT to_regclass('public.payments') IS NOT NULL") || exit $$?; \
	if [ "$$schema_exists" = "f" ]; then \
		psql "$(DB_URL)" -v ON_ERROR_STOP=1 -1 -f migrations/001_initial_schema.sql; \
	else \
		echo "Initial schema is already present; preserving existing data"; \
	fi
	psql "$(DB_URL)" -v ON_ERROR_STOP=1 -f migrations/002_indexes_and_maintenance.sql

db-shell: ## Открыть psql консоль
	psql "$(DB_URL)" -v ON_ERROR_STOP=1

db-stats: ## Статистика платежей в БД
	@psql "$(DB_URL)" -v ON_ERROR_STOP=1 \
		-c "SELECT currency, status, COUNT(*) as count, SUM(amount)/100.0 as total_rub FROM payments GROUP BY currency, status ORDER BY count DESC;" \
		-c "SELECT 'Idempotency keys' as metric, COUNT(*) as count FROM idempotency_keys UNION ALL SELECT 'Processed Kafka offsets', COUNT(*) FROM processed_kafka_offsets UNION ALL SELECT 'Outbox pending', COUNT(*) FROM outbox_events WHERE status = 'pending';"

db-reset: ## Очистить все данные (осторожно!)
	@echo "$(YELLOW)Resetting database...$(NC)"
	@psql "$(DB_URL)" -v ON_ERROR_STOP=1 \
		-c "TRUNCATE payments, idempotency_keys, processed_kafka_offsets, outbox_events CASCADE;"
	@echo "$(GREEN)Database reset$(NC)"

# СБОРКА И ЗАПУСК

build: ## Собрать оба бинарника
	@echo "$(YELLOW)Building...$(NC)"
	go build -o bin/api      ./cmd/api/
	go build -o bin/processor ./cmd/processor/
	@echo "$(GREEN)Built: bin/api, bin/processor$(NC)"

run-api: ## Запустить Payment API
	@echo "$(GREEN)Starting Payment API on :8080$(NC)"
	DATABASE_URL=$(DB_URL) \
	KAFKA_BROKERS=$(KAFKA_BROKERS) \
	KAFKA_TOPIC=payments \
	go run ./cmd/api

run-processor: ## Запустить Payment Processor
	@echo "$(GREEN)Starting Payment Processor$(NC)"
	DATABASE_URL=$(DB_URL) \
	KAFKA_BROKERS=$(KAFKA_BROKERS) \
	KAFKA_TOPIC=payments \
	KAFKA_CONSUMER_GROUP_ID=payment-processor-v1 \
	go run ./cmd/processor

# ТЕСТЫ

test: ## Модульные тесты (без инфраструктуры)
	@echo "$(YELLOW)Running unit tests...$(NC)"
	go test ./internal/domain/... -v -race

test-integration: ## Интеграционные тесты (нужна инфраструктура)
	@echo "$(YELLOW)Running integration tests...$(NC)"
	@echo "  Make sure 'make up' was run first"
	DATABASE_URL=$(DB_URL) \
	go test ./... -tags=integration -v -timeout=60s

bench: ## Бенчмарки
	DATABASE_URL=$(DB_URL) \
	go test ./... -tags=integration -bench=. -benchmem -run=^$$

test-exactly-once: ## Тест exactly-once гарантий (bash скрипт)
	@chmod +x scripts/test_exactly_once.sh
	API_URL=http://localhost:8080 \
	DATABASE_URL=$(DB_URL) \
	./scripts/test_exactly_once.sh

# НАГРУЗОЧНАЯ ПРОВЕРКА

load-test:
	@echo "$(YELLOW)Sending 10000 payments...$(NC)"

	@seq 10000 | xargs -P 100 -I {} bash -c '\
		curl --max-time 5 -s -o /dev/null \
			-w "%{http_code}\n" \
			-X POST http://localhost:8080/payments \
			-H "Content-Type: application/json" \
			-H "Idempotency-Key: $$(uuidgen)" \
			-d "{\"amount\": $$((RANDOM % 10000 + 100)), \"currency\": \"RUB\", \"source\": \"card_{}\", \"destination\": \"merchant_$$((RANDOM % 10))\"}" \
	'

	@echo "$(GREEN)Done!$(NC)"
	@$(MAKE) db-stats

# КОД КАЧЕСТВО

lint: ## Линтинг (нужен golangci-lint)
	golangci-lint run ./...

fmt: ## Форматирование
	gofmt -w .
	goimports -w .

vet: ## go vet
	go vet ./...

check: vet lint test ## Все проверки

# ДЕМОНСТРАЦИЯ

demo: ## Полная демонстрация exactly-once
	@echo ""
	@echo "$(GREEN)╔══════════════════════════════════════════╗$(NC)"
	@echo "$(GREEN)║   Exactly-Once Payment System Demo       ║$(NC)"
	@echo "$(GREEN)╚══════════════════════════════════════════╝$(NC)"
	@echo ""
	@echo "$(YELLOW)Step 1:$(NC) Создаём платёж с idempotency key..."
	@KEY=$$(uuidgen); \
	echo "  Key: $$KEY"; \
	echo "  Sending request 1..."; \
	R1=$$(curl -s -X POST http://localhost:8080/payments \
		-H "Content-Type: application/json" \
		-H "Idempotency-Key: $$KEY" \
		-d '{"amount":9900,"currency":"RUB","source":"card_visa","destination":"merchant_coffee"}'); \
	echo "  Response 1: $$R1"; \
	echo ""; \
	echo "$(YELLOW)Step 2:$(NC) Повторяем ТОТЖЕ запрос (ретрай клиента)..."; \
	R2=$$(curl -s -X POST http://localhost:8080/payments \
		-H "Content-Type: application/json" \
		-H "Idempotency-Key: $$KEY" \
		-d '{"amount":9900,"currency":"RUB","source":"card_visa","destination":"merchant_coffee"}'); \
	echo "  Response 2: $$R2"; \
	echo ""; \
	ID1=$$(echo $$R1 | python3 -c "import sys,json;print(json.load(sys.stdin).get('id','?'))" 2>/dev/null); \
	ID2=$$(echo $$R2 | python3 -c "import sys,json;print(json.load(sys.stdin).get('id','?'))" 2>/dev/null); \
	if [ "$$ID1" = "$$ID2" ] && [ "$$ID1" != "?" ]; then \
		echo "$(GREEN)✓ HTTP IDEMPOTENCY: оба ответа вернули тот же payment_id=$$ID1$(NC)"; \
	else \
		echo "$(YELLOW)IDs: $$ID1 vs $$ID2$(NC)"; \
	fi
