.DEFAULT_GOAL := help

COMPOSE_ENV_FILE ?= $(if $(wildcard .env),.env,.env.example)
SIMULATOR_ARGS ?= --rate 5 --speedup 1 --seed 42 --duration 300
ARGS ?=

.PHONY: help install up up-full down reset logs ps topics lint format test test-integration contract-schema contract-schema-check simulate inject smoke processor verify

help: ## Show available targets
	@printf "CityFlow targets:\n"
	@printf "  %-18s %s\n" "install" "Install Python dependencies with uv"
	@printf "  %-18s %s\n" "up" "Start the core profile"
	@printf "  %-18s %s\n" "up-full" "Start the full profile"
	@printf "  %-18s %s\n" "down" "Stop all profiles"
	@printf "  %-18s %s\n" "reset" "Remove Docker volumes after confirmation"
	@printf "  %-18s %s\n" "logs" "Follow service logs"
	@printf "  %-18s %s\n" "ps" "Show service status"
	@printf "  %-18s %s\n" "topics" "List Kafka topics"
	@printf "  %-18s %s\n" "lint" "Run Ruff lint"
	@printf "  %-18s %s\n" "format" "Format Python files"
	@printf "  %-18s %s\n" "test" "Run unit tests"
	@printf "  %-18s %s\n" "test-integration" "Run integration tests"
	@printf "  %-18s %s\n" "contract-schema" "Export the ParkingEvent JSON Schema"
	@printf "  %-18s %s\n" "contract-schema-check" "Check the committed ParkingEvent JSON Schema"
	@printf "  %-18s %s\n" "simulate" "Run the seeded simulator"
	@printf "  %-18s %s\n" "inject" "Inject a fault"
	@printf "  %-18s %s\n" "smoke" "Run the smoke test"
	@printf "  %-18s %s\n" "processor" "Run the stream processor (needs make up)"
	@printf "  %-18s %s\n" "verify" "Check the live slice end to end (processor running, simulator stopped)"

install: ## Install Python 3.12 dependencies with uv
	uv sync

up: ## Start the core profile (Kafka, PostgreSQL, ClickHouse)
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile core up -d --wait

up-full: ## Start the full profile
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile full up -d --wait kafka postgres clickhouse
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile full run --rm kafka-init
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile full up -d --wait airflow-webserver airflow-scheduler

down: ## Stop all profiles
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile core --profile full down

reset: ## Stop containers and remove Docker volumes after confirmation
	@printf "This removes CityFlow Docker volumes. Continue? [y/N] " && read answer && case "$$answer" in y|Y|yes|YES) docker compose --env-file $(COMPOSE_ENV_FILE) --profile core --profile full down -v ;; *) echo "Reset cancelled." ;; esac

logs: ## Follow service logs
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile core --profile full logs -f

ps: ## Show service status
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile core --profile full ps

topics: ## List Kafka topics
	docker compose --env-file $(COMPOSE_ENV_FILE) --profile core exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

lint: ## Run Ruff lint
	uv run ruff check .

format: ## Format Python and show formatting differences
	uv run ruff format .

test: ## Run the same lint, format, and coverage checks as CI
	uv run ruff check .
	uv run ruff format --check .
	uv run pytest -m "not integration" --cov=. --cov-report=term-missing:skip-covered

test-integration: ## Run Docker-backed integration tests
	uv run pytest -m integration

contract-schema: ## Export the frozen ParkingEvent JSON Schema
	uv run python -m contracts.export_schema

contract-schema-check: ## Check that the committed JSON Schema matches the contract model
	uv run python -m contracts.export_schema --check

simulate: ## Start or run the seeded simulator
	uv run python -m simulator run $(SIMULATOR_ARGS)

inject: ## Inject a seeded fault
	uv run python scripts/inject_fault.py $(ARGS)

smoke: ## Run the end-to-end smoke test
	uv run python scripts/smoke_test.py

processor: ## Run the stream processor (Kafka -> PostgreSQL -> ClickHouse)
	uv run python -m processor

verify: ## Inject the plan's scenarios and check both databases (processor running, simulator stopped)
	uv run python scripts/verify_slice.py

