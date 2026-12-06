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
# With FLOCI=1 they live on Floci, the local AWS emulator, instead: an S3 bucket
# and a DynamoDB table that Terraform creates (`make infra-up` first). The
# pipeline never creates them itself.
FLOCI ?=
FLOCI_IMAGE ?= floci/floci:2.6.0
FLOCI_ENDPOINT ?= http://localhost:4566
LAKE_URL ?= $(if $(FLOCI),s3://retail-lake,file://data/lake)
STATE_URL ?= $(if $(FLOCI),dynamodb://etl_control,file://data/state)
# Floci accepts any credentials: these are placeholders, not secrets
FLOCI_ENV = $(if $(FLOCI),AWS_ENDPOINT_URL=$(FLOCI_ENDPOINT) AWS_ACCESS_KEY_ID=test \
	AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1 \
	DUCKDB_S3_ENDPOINT=$(patsubst http://%,%,$(FLOCI_ENDPOINT)) DUCKDB_S3_URL_STYLE=path \
	DUCKDB_S3_USE_SSL=false,)

# Local warehouse built by dbt from the lake (silver and gold)
WAREHOUSE_PATH ?= $(CURDIR)/data/warehouse/retail.duckdb
DBT_DIR := scenarios/01-retail-ecommerce/dbt
DBT_ENV = DBT_TARGET=$(if $(FLOCI),s3,local) LAKE_PATH=$(if $(FLOCI),$(LAKE_URL),$(CURDIR)/data/lake) \
	WAREHOUSE_PATH=$(WAREHOUSE_PATH) \
	DBT_SEND_ANONYMOUS_USAGE_STATS=false
TF_LOCAL := platform/terraform/envs/local

.PHONY: setup lint format test test-db clean db-up db-down data-download backfill replay extract compact ingest transform floci-up floci-down
.PHONY: infra-up infra-plan infra-destroy infra-check
.PHONY: bi-snapshot bi-bundle bi-image bi-up bi-refresh bi-check bi-down
.PHONY: tools airflow-wait test-dags platform-check cluster-up cluster-down airflow-image airflow-up airflow-down airflow-ui airflow-trigger

# Orchestration: Airflow on a local kind cluster (needs Docker, kind, kubectl and helm)
CLUSTER ?= data-platform
# kind, kubectl, helm and terraform are downloaded into the repository by `make tools`, at
# these versions, and every target uses those copies first
KIND_VERSION ?= v0.33.0
KUBECTL_VERSION ?= v1.37.0
HELM_VERSION ?= v4.3.2
TERRAFORM_VERSION ?= v1.17.3
TOOLS_BIN := $(CURDIR)/.tools/bin
# Called by full path: macOS ships make 3.81, which runs simple commands with
# its original PATH and would miss tools added to it here.
KIND := $(TOOLS_BIN)/kind
KUBECTL := $(TOOLS_BIN)/kubectl
HELM := $(TOOLS_BIN)/helm
TERRAFORM := $(TOOLS_BIN)/terraform
AIRFLOW_VERSION ?= 3.2.2
AIRFLOW_CHART_VERSION ?= 1.22.0
AIRFLOW_NS ?= airflow
# A new tag on every deploy, so Kubernetes always restarts pods on the new code
AIRFLOW_IMAGE := retail-airflow:local-$(shell date +%Y%m%d%H%M%S)
AIRFLOW_VENV := .venv-airflow

setup: ## Create .venv (Python version in .python-version) and download kind, kubectl, helm and terraform
	@command -v $(UV) >/dev/null 2>&1 || { \
		echo "uv is not installed. On macOS: brew install uv"; \
		echo "Other systems: https://docs.astral.sh/uv/getting-started/installation/"; \
		exit 1; }
	rm -rf $(VENV)
	$(UV) venv $(VENV)
	$(UV) pip install --python $(BIN)/python -e ".[dev]"
	@$(MAKE) --no-print-directory tools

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

transform: ## Build and test silver and gold with dbt (data/warehouse/retail.duckdb)
	mkdir -p $(dir $(WAREHOUSE_PATH))
	$(FLOCI_ENV) $(DBT_ENV) $(BIN)/dbt build --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR)

floci-up: ## Start Floci, the local AWS emulator, on port 4566 (data kept in data/floci)
	mkdir -p data/floci
	@docker start floci >/dev/null 2>&1 || docker run -d --name floci -p 4566:4566 \
		-e FLOCI_STORAGE_MODE=persistent -v $(CURDIR)/data/floci:/app/data $(FLOCI_IMAGE)
	@for i in $$(seq 1 30); do curl -sf $(FLOCI_ENDPOINT)/_floci/health >/dev/null && exit 0; sleep 1; done; \
	echo "Floci didn't become ready: docker logs floci"; exit 1

floci-down: ## Stop Floci (its data stays in data/floci for the next floci-up)
	docker rm -f floci

infra-up: floci-up tools ## Create the lake bucket, state table and catalog on Floci with Terraform
	$(TERRAFORM) -chdir=$(TF_LOCAL) init -input=false -upgrade=false
	$(TERRAFORM) -chdir=$(TF_LOCAL) apply -input=false -auto-approve
	@echo "Ready. Run the pipeline on Floci with FLOCI=1, e.g. make ingest FLOCI=1"

infra-plan: tools ## Show what Terraform would change on Floci (nothing, if all is in sync)
	$(TERRAFORM) -chdir=$(TF_LOCAL) init -input=false -upgrade=false
	$(TERRAFORM) -chdir=$(TF_LOCAL) plan -input=false

infra-destroy: tools ## Delete the Floci lake, state table and catalog (the data in them is lost)
	$(TERRAFORM) -chdir=$(TF_LOCAL) destroy -input=false -auto-approve

infra-check: tools ## Check Terraform formatting and validate every environment (no emulator needed)
	$(TERRAFORM) fmt -check -recursive platform/terraform
	$(TERRAFORM) -chdir=$(TF_LOCAL) init -input=false -backend=false -upgrade=false
	$(TERRAFORM) -chdir=$(TF_LOCAL) validate

test-dags: ## Check the Airflow DAGs in their own virtualenv (Airflow pinned with its constraints)
	$(UV) venv -q --allow-existing --python 3.12 $(AIRFLOW_VENV)
	$(UV) pip install -q --python $(AIRFLOW_VENV)/bin/python "apache-airflow==$(AIRFLOW_VERSION)" pytest pyyaml \
		--constraint https://raw.githubusercontent.com/apache/airflow/constraints-$(AIRFLOW_VERSION)/constraints-3.12.txt
	$(AIRFLOW_VENV)/bin/pytest -q platform/airflow/tests

tools: ## Download kind, kubectl, helm and terraform (pinned, checksums verified) into .tools/bin
	@KIND_VERSION=$(KIND_VERSION) KUBECTL_VERSION=$(KUBECTL_VERSION) HELM_VERSION=$(HELM_VERSION) \
		TERRAFORM_VERSION=$(TERRAFORM_VERSION) \
		TOOLS_BIN=$(TOOLS_BIN) platform/scripts/install-tools.sh

platform-check: tools ## Check that Docker is installed and running (kind, kubectl and helm come from make tools)
	@command -v docker >/dev/null || { echo "Docker isn't installed: get Docker Desktop from https://www.docker.com/products/docker-desktop/"; exit 1; }
	@docker info >/dev/null 2>&1 || { echo "Docker isn't running: start Docker Desktop"; exit 1; }
	@echo "Docker, kind, kubectl and helm are ready."

cluster-up: platform-check ## Create the local kind cluster, sharing data/ with it
	mkdir -p data
	@$(KIND) get clusters 2>/dev/null | grep -qx $(CLUSTER) && echo "Cluster $(CLUSTER) already exists." || \
		sed "s|\$${DATA_DIR}|$(CURDIR)/data|" platform/airflow/kind-cluster.yaml | $(KIND) create cluster --config -

cluster-down: ## Delete the kind cluster (your data/ folder is kept)
	$(KIND) delete cluster --name $(CLUSTER)

airflow-image: tools ## Build the Airflow image with the pipeline code and load it into the cluster
	docker build -f platform/airflow/Dockerfile --build-arg AIRFLOW_VERSION=$(AIRFLOW_VERSION) -t $(AIRFLOW_IMAGE) .
	$(KIND) load docker-image $(AIRFLOW_IMAGE) --name $(CLUSTER)

airflow-up: airflow-image ## Deploy (or redeploy) Airflow on the cluster with the current code
	@docker network connect kind retail-db 2>/dev/null || true  # the store, reachable as retail-db
	@docker network connect kind floci 2>/dev/null || true  # Floci, if running, as floci
	@# finished setup jobs can't be changed: remove them so this deploy runs them again
	@$(KUBECTL) delete job --namespace $(AIRFLOW_NS) --ignore-not-found \
		airflow-run-airflow-migrations airflow-create-user >/dev/null 2>&1 || true
	$(HELM) repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
	$(HELM) upgrade --install airflow apache-airflow/airflow --version $(AIRFLOW_CHART_VERSION) \
		--namespace $(AIRFLOW_NS) --create-namespace -f platform/airflow/values.yaml \
		--set-string images.airflow.tag=$(lastword $(subst :, ,$(AIRFLOW_IMAGE))) \
		--wait --timeout 15m
	@echo "Airflow is up. Run 'make airflow-ui' and open http://localhost:8080 (admin / admin)."

airflow-down: ## Remove Airflow from the cluster (the cluster and data/ are kept)
	$(HELM) uninstall airflow --namespace $(AIRFLOW_NS)

airflow-ui: ## Open the Airflow UI on http://localhost:8080 (keeps running; Ctrl+C to stop)
	$(KUBECTL) port-forward svc/airflow-api-server 8080:8080 --namespace $(AIRFLOW_NS)

airflow-wait: ## Wait until retail_daily finishes a run (fails if a run fails)
	KUBECTL=$(KUBECTL) AIRFLOW_NS=$(AIRFLOW_NS) platform/airflow/scripts/wait-for-run.sh

airflow-trigger: ## Run the retail pipeline for the next simulated day now
	@pod=$$($(KUBECTL) get pod --namespace $(AIRFLOW_NS) -l component=scheduler -o name | head -1); \
	for i in $$(seq 1 24); do \
		$(KUBECTL) exec --namespace $(AIRFLOW_NS) $$pod -c scheduler -- \
			airflow dags unpause retail_daily >/dev/null 2>&1 && break; \
		echo "Waiting for Airflow to load the DAG..."; sleep 5; \
	done; \
	$(KUBECTL) exec --namespace $(AIRFLOW_NS) $$pod -c scheduler -- airflow dags trigger retail_daily

# --- BI prototype: Superset on the gold layer ---------------------------------------
SUPERSET_VERSION ?= 6.1.0
BI_DIR := scenarios/01-retail-ecommerce/bi
BI_DATA := data/bi
# Superset reads this copy of gold, never the warehouse Airflow rebuilds every hour
BI_SNAPSHOT := $(BI_DATA)/retail.duckdb

bi-snapshot: ## Copy the gold tables into data/bi/retail.duckdb for Superset
	$(BIN)/python -m retail.bi snapshot --warehouse $(WAREHOUSE_PATH) --out $(BI_SNAPSHOT)

bi-bundle: bi-snapshot ## Generate the Superset dashboards bundle from bi/measures.yml and bi/dashboards.yml
	$(BIN)/python -m retail.bi bundle --bi-dir $(BI_DIR) --snapshot $(BI_SNAPSHOT) \
		--database-uri duckdb:////app/bi/retail.duckdb --out $(BI_DATA)/bundle.zip

bi-image: ## Build the Superset image, with the pipeline's DuckDB version
	docker build -f platform/superset/Dockerfile --build-arg SUPERSET_VERSION=$(SUPERSET_VERSION) \
		--build-arg DUCKDB_VERSION=$$($(BIN)/python -c "import duckdb; print(duckdb.__version__)") \
		-t retail-superset:$(SUPERSET_VERSION) .

bi-up: bi-image bi-bundle ## Start Superset on http://localhost:8088 (admin / admin) with the retail dashboards
	mkdir -p data/superset && chmod a+rwx data/superset
	@test -s data/superset/secret_key || $(BIN)/python -c "import secrets; print(secrets.token_urlsafe(42))" > data/superset/secret_key
	@docker rm -f superset >/dev/null 2>&1 || true
	docker run -d --name superset -p 8088:8088 \
		-e SUPERSET_SECRET_KEY="$$(cat data/superset/secret_key)" \
		-v $(CURDIR)/data/superset:/app/superset_home -v $(CURDIR)/$(BI_DATA):/app/bi:ro \
		retail-superset:$(SUPERSET_VERSION)
	@for i in $$(seq 1 60); do curl -sf http://localhost:8088/health >/dev/null && break; sleep 2; done
	docker exec superset superset db upgrade
	@docker exec superset superset fab create-admin --username admin --firstname Admin \
		--lastname Local --email admin@localhost --password admin || true
	docker exec superset superset init
	docker exec superset python /app/bi-tools/import_bundle.py /app/bi/bundle.zip
	@echo "Superset is up: http://localhost:8088 (admin / admin), dashboards under 'Retail'."

bi-refresh: bi-bundle ## Refresh the dashboards with the latest gold (Superset keeps running)
	docker exec superset python /app/bi-tools/import_bundle.py /app/bi/bundle.zip

bi-check: ## Run every dashboard chart through Superset and report its result
	docker exec superset python /app/bi-tools/check_dashboards.py $(BI_CHECK_ARGS)

bi-down: ## Stop Superset (dashboards and users stay in data/superset)
	docker rm -f superset
