PYTHON ?= python3
VENV := .venv
BIN := $(VENV)/bin

# Local store database for the retail project (a plain Postgres container for now)
DATABASE_URL ?= postgresql://postgres:postgres@localhost:5432/postgres
REPLAY_DAYS ?= 90
SEED ?= 2026

.PHONY: setup lint format test test-db clean db-up db-down data-download backfill

setup: ## Create a virtual environment and install dev tools
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install -e ".[dev]"

lint: ## Check code style
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .

format: ## Fix code style
	$(BIN)/ruff check --fix .
	$(BIN)/ruff format .

test: ## Run the tests (Postgres tests are skipped)
	$(BIN)/pytest

test-db: ## Run all tests, including Postgres tests (needs `make db-up`)
	TEST_DATABASE_URL=$(DATABASE_URL) $(BIN)/pytest

db-up: ## Start a local Postgres 16 container for the store database
	docker run -d --name retail-db -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:16

db-down: ## Stop and remove the local Postgres container
	docker rm -f retail-db

data-download: ## Download Olist from Kaggle into data/olist (needs a Kaggle API token)
	$(BIN)/pip install -q kaggle
	$(BIN)/kaggle datasets download -d olistbr/brazilian-ecommerce -p data/olist --unzip

backfill: ## Load Olist history into the store, keeping the last REPLAY_DAYS for replay
	$(BIN)/python -m retail.backfill --olist-dir data/olist --database-url $(DATABASE_URL) \
		--replay-days $(REPLAY_DAYS) --seed $(SEED) --reset

clean: ## Remove the virtual environment and caches
	rm -rf $(VENV) .pytest_cache .ruff_cache
