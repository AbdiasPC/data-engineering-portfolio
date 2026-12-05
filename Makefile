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

.PHONY: setup lint format test test-db clean db-up db-down data-download backfill replay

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

backfill: ## Reset store, ledger and clickstream; load Olist history, keep last REPLAY_DAYS for replay
	rm -rf data/ledger data/raw/clickstream
	$(BIN)/python -m retail.backfill --olist-dir data/olist --database-url $(DATABASE_URL) \
		--replay-days $(REPLAY_DAYS) --seed $(SEED) --reset

clean: ## Remove the virtual environment and caches
	rm -rf $(VENV) .pytest_cache .ruff_cache

replay: ## Replay the next DAYS simulated days: store changes and clickstream (make replay DAYS=30)
	$(BIN)/python -m retail.replay --olist-dir data/olist --ledger-dir data/ledger \
		--database-url $(DATABASE_URL) --days $(DAYS) \
		--clickstream-dir data/raw/clickstream --clickstream-scale $(CLICKSTREAM_SCALE)
