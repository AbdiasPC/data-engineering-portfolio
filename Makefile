UV ?= uv
VENV := .venv
BIN := $(VENV)/bin

# Local store database for the retail project (a plain Postgres container for now)
DATABASE_URL ?= postgresql://postgres:postgres@localhost:5432/postgres
REPLAY_DAYS ?= 90
SEED ?= 2026
DAYS ?= 1
# Share of browsing sessions to generate; purchases are never sampled
CLICKSTREAM_SCALE ?= 0.1

# Data lake and extraction state: local folders by default (free, nothing to set up).
# `make floci-up` starts a local AWS emulator; then use LAKE_URL=s3://retail-lake and
# STATE_URL=dynamodb://etl_control with FLOCI=1. Buckets and tables are created automatically.
LAKE_URL ?= file://data/lake
STATE_URL ?= file://data/state
FLOCI ?=

# Local warehouse built by dbt from the lake (silver layer)
WAREHOUSE_PATH ?= $(CURDIR)/data/warehouse/retail.duckdb
DBT_DIR := scenarios/01-retail-ecommerce/dbt
DBT_ENV = LAKE_PATH=$(CURDIR)/data/lake WAREHOUSE_PATH=$(WAREHOUSE_PATH) \
	DBT_SEND_ANONYMOUS_USAGE_STATS=false
FLOCI_ENV = $(if $(FLOCI),AWS_ENDPOINT_URL=http://localhost:4566 AWS_ACCESS_KEY_ID=test \
	AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1,)

.PHONY: setup lint format test test-db clean db-up db-down data-download backfill replay extract compact ingest transform floci-up floci-down

setup: ## Create .venv with the Python version in .python-version and install dev tools
	@command -v $(UV) >/dev/null 2>&1 || { \
		echo "uv is not installed. On macOS: brew install uv"; \
		echo "Other systems: https://docs.astral.sh/uv/getting-started/installation/"; \
		exit 1; }
	rm -rf $(VENV)
	$(UV) venv $(VENV)
	$(UV) pip install --python $(BIN)/python -e ".[dev]"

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
	@# six: the Kaggle CLI imports it without declaring it as a dependency
	$(UV) pip install --python $(BIN)/python -q kaggle six
	$(BIN)/kaggle datasets download -d olistbr/brazilian-ecommerce -p data/olist --unzip

backfill: ## Reset store and everything derived from it; load Olist history, keep last REPLAY_DAYS for replay
	rm -rf data/ledger data/raw/clickstream data/lake data/state data/warehouse
	$(BIN)/python -m retail.backfill --olist-dir data/olist --database-url $(DATABASE_URL) \
		--replay-days $(REPLAY_DAYS) --seed $(SEED) --reset

clean: ## Remove the virtual environment and caches
	rm -rf $(VENV) .pytest_cache .ruff_cache

replay: ## Replay the next DAYS simulated days: store changes and clickstream (make replay DAYS=30)
	$(BIN)/python -m retail.replay --olist-dir data/olist --ledger-dir data/ledger \
		--database-url $(DATABASE_URL) --days $(DAYS) \
		--clickstream-dir data/raw/clickstream --clickstream-scale $(CLICKSTREAM_SCALE)

extract: ## Extract store changes since the last run into the bronze layer of the lake
	$(FLOCI_ENV) $(BIN)/python -m retail.extract --database-url $(DATABASE_URL) \
		--lake $(LAKE_URL) --state $(STATE_URL)

compact: ## Compact raw clickstream files into bronze Parquet (only days that changed)
	$(FLOCI_ENV) $(BIN)/python -m retail.compact --raw file://data/raw/clickstream --lake $(LAKE_URL)

ingest: extract compact ## Extract the store and compact the clickstream into bronze

transform: ## Build and test the silver layer with dbt (data/warehouse/retail.duckdb)
	mkdir -p $(dir $(WAREHOUSE_PATH))
	$(DBT_ENV) $(BIN)/dbt build --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR)

floci-up: ## Start the Floci local AWS emulator (S3, DynamoDB and more) on port 4566
	docker run -d --name floci -p 4566:4566 floci/floci:latest

floci-down: ## Stop and remove the Floci emulator
	docker rm -f floci
