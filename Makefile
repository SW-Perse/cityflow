.DEFAULT_GOAL := help

.PHONY: help install up up-full down reset logs ps topics lint format test test-integration contract-schema simulate inject smoke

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
	@printf "  %-18s %s\n" "simulate" "Run the seeded simulator"
	@printf "  %-18s %s\n" "inject" "Inject a fault"
	@printf "  %-18s %s\n" "smoke" "Run the smoke test"

install: ## Install Python 3.12 dependencies with uv
	uv sync

up: ## Start the core profile (Kafka, PostgreSQL, ClickHouse)
	docker compose --profile core up -d --wait

up-full: ## Start the full profile
	docker compose --profile full up -d --wait

down: ## Stop all profiles
	docker compose --profile core --profile full down

reset: ## Stop containers and remove Docker volumes after confirmation
	@printf "This removes CityFlow Docker volumes. Continue? [y/N] " && read answer && case "$$answer" in y|Y|yes|YES) docker compose --profile core --profile full down -v ;; *) echo "Reset cancelled." ;; esac

logs: ## Follow service logs
	docker compose --profile core --profile full logs -f

ps: ## Show service status
	docker compose --profile core --profile full ps

topics: ## List Kafka topics
	docker compose --profile core exec kafka kafka-topics --bootstrap-server localhost:9092 --list

lint: ## Run Ruff lint
	uv run ruff check .

format: ## Format Python and show formatting differences
	uv run ruff format .

test: ## Run unit tests without Docker
	uv run pytest -m "not integration"

test-integration: ## Run Docker-backed integration tests
	uv run pytest -m integration

contract-schema: ## Export the frozen ParkingEvent JSON Schema
	uv run python -m contracts.export_schema

simulate: ## Start or run the seeded simulator
	@printf "Not implemented yet: the seeded simulator is a later J2 deliverable.\n" >&2; exit 1

inject: ## Inject a seeded fault
	@printf "Not implemented yet: scripts/inject_fault.py is a later J2 deliverable.\n" >&2; exit 1

smoke: ## Run the end-to-end smoke test
	@printf "Not implemented yet: scripts/smoke_test.py is a later J2 deliverable.\n" >&2; exit 1
