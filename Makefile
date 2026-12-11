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
# With ON_AWS=1 they live on the real AWS account, in the bucket and table that
# make aws-apply created (sign in first with make aws-login).
FLOCI ?=
ON_AWS ?=
FLOCI_IMAGE ?= floci/floci:2.6.0
FLOCI_ENDPOINT ?= http://localhost:4566
LAKE_URL ?= $(if $(ON_AWS),s3://retail-lake-$(AWS_ACCOUNT)-$(AWS_REGION),$(if $(FLOCI),s3://retail-lake,file://data/lake))
STATE_URL ?= $(if $(ON_AWS)$(FLOCI),dynamodb://etl_control,file://data/state)
# Floci accepts any credentials: these are placeholders, not secrets
FLOCI_ENV = $(if $(FLOCI),AWS_ENDPOINT_URL=$(FLOCI_ENDPOINT) AWS_ACCESS_KEY_ID=test \
	AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1 \
	DUCKDB_S3_ENDPOINT=$(patsubst http://%,%,$(FLOCI_ENDPOINT)) DUCKDB_S3_URL_STYLE=path \
	DUCKDB_S3_USE_SSL=false,)

# Data operations monitor: every step of one make command is one execution
# (Airflow uses its DAG run instead). See retail/ops.py.
ifndef RETAIL_EXECUTION_ID
RETAIL_EXECUTION_ID := make-$(shell date -u +%Y%m%dT%H%M%S)-$(shell od -An -N3 -tx1 /dev/urandom | tr -d ' \n')
endif
export RETAIL_EXECUTION_ID
export RETAIL_ORCHESTRATOR ?= make
REGION_ENV = $(if $(ON_AWS),AWS_DEFAULT_REGION=$(AWS_REGION))

# Local warehouse built by dbt from the lake (silver and gold)
WAREHOUSE_PATH ?= $(CURDIR)/data/warehouse/retail.duckdb
DBT_DIR := scenarios/01-retail-ecommerce/dbt
DBT_ENV = DBT_TARGET=$(if $(ON_AWS)$(FLOCI),s3,local) LAKE_PATH=$(if $(ON_AWS)$(FLOCI),$(LAKE_URL),$(CURDIR)/data/lake) \
	WAREHOUSE_PATH=$(WAREHOUSE_PATH) \
	DBT_SEND_ANONYMOUS_USAGE_STATS=false
TF_LOCAL := platform/terraform/envs/local

# Real AWS (the cloud window). No access keys: `make aws-login` signs the AWS CLI
# in with your console login (browser, MFA) and Terraform borrows its
# short-lived credentials through a second profile. Region is the project's
# home Region, fixed when the account was created.
AWS_REGION ?= us-east-2
AWS_LOGIN_PROFILE ?= portfolio
AWS_TF_PROFILE ?= portfolio-tf
TF_AWS := platform/terraform/envs/aws
TF_AWS_BOOTSTRAP := platform/terraform/envs/aws-bootstrap
CATALOG_DATABASE ?= retail_lake
# Monitoring tables of every project (retail_executions, ...): see retail/ops.py
OPS_DATABASE ?= data_ops
ATHENA_WORKGROUP ?= retail
# In CI the credentials come from OIDC, not a profile: run with AWS_TF_PROFILE=
# and AWS_STATE_BUCKET=… (the bootstrap's local state isn't there)
AWS_TF_ENV = $(if $(AWS_TF_PROFILE),AWS_PROFILE=$(AWS_TF_PROFILE)) TF_VAR_region=$(AWS_REGION)
AWS_STATE_BUCKET ?=

.PHONY: setup lint format test test-db clean db-up db-down data-download backfill replay extract load-bronze compact ingest transform publish monitor athena-check floci-up floci-down
.PHONY: infra-up infra-plan infra-destroy infra-check
.PHONY: aws-login aws-logout aws-whoami aws-bootstrap aws-init aws-plan aws-apply aws-destroy
.PHONY: vm-shell vm-airflow-ui vm-superset project-status project-pause project-resume
.PHONY: bi-snapshot bi-bundle bi-image bi-up bi-refresh bi-check bi-down
.PHONY: FORCE airflow-aws-login tools airflow-wait test-dags platform-check cluster-up cluster-down airflow-image airflow-up airflow-down airflow-ui airflow-trigger

# Orchestration: Airflow on a local kind cluster (needs Docker, kind, kubectl and helm)
CLUSTER ?= data-platform
# kind, kubectl, helm, terraform and the AWS CLI are downloaded into the repository by
# `make tools`, at these versions, and every target uses those copies first
KIND_VERSION ?= v0.33.0
KUBECTL_VERSION ?= v1.37.0
HELM_VERSION ?= v4.3.2
TERRAFORM_VERSION ?= v1.17.3
# 2.32.0 or later is needed for `aws login`
AWSCLI_VERSION ?= 2.43.4
# The AWS CLI's plugin for Systems Manager sessions (make vm-shell and friends)
SSM_PLUGIN_VERSION ?= 1.2.896.0
TOOLS_BIN := $(CURDIR)/.tools/bin
# Called by full path: macOS ships make 3.81, which runs simple commands with
# its original PATH and would miss tools added to it here.
KIND := $(TOOLS_BIN)/kind
KUBECTL := $(TOOLS_BIN)/kubectl
HELM := $(TOOLS_BIN)/helm
TERRAFORM := $(TOOLS_BIN)/terraform
AWS := $(TOOLS_BIN)/aws

ifdef ON_AWS
ifdef FLOCI
$(error Choose one: ON_AWS=1 or FLOCI=1)
endif
AWS_ACCOUNT := $(shell $(AWS) sts get-caller-identity --profile $(AWS_TF_PROFILE) --query Account --output text 2>/dev/null)
ifeq ($(AWS_ACCOUNT),)
$(error Not signed in to AWS: run make aws-login first)
endif
endif
# The pipeline's AWS credentials: short-lived keys from the CLI login, loaded
# into the command's environment by the shell (so make never prints them).
# boto3 and DuckDB both read them from there.
AWS_RUN_ENV = $(if $(ON_AWS),eval "$$($(AWS) configure export-credentials --profile $(AWS_LOGIN_PROFILE) --format env)" && \
	AWS_DEFAULT_REGION=$(AWS_REGION),)
AIRFLOW_VERSION ?= 3.2.2
AIRFLOW_CHART_VERSION ?= 1.22.0
AIRFLOW_NS ?= airflow
# A new tag on every deploy, so Kubernetes always restarts pods on the new code
AIRFLOW_IMAGE := retail-airflow:local-$(shell date +%Y%m%d%H%M%S)
AIRFLOW_VENV := .venv-airflow

setup: ## Create .venv (Python version in .python-version) and download kind, kubectl, helm, terraform and the AWS CLI
	@command -v $(UV) >/dev/null 2>&1 || { \
		echo "uv is not installed. On macOS: brew install uv"; \
		echo "Other systems: https://docs.astral.sh/uv/getting-started/installation/"; \
		exit 1; }
	rm -rf $(VENV)
	@# --locked: install exactly the versions in uv.lock, and fail if it's out of date
	$(UV) sync --locked --extra dev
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
	docker run -d --name retail-db -e POSTGRES_PASSWORD=postgres -p 127.0.0.1:5432:5432 postgres:16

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

replay: ## Replay the next DAYS simulated days: store changes, and web events into the lake's raw zone
	$(AWS_RUN_ENV) $(FLOCI_ENV) $(BIN)/python -m retail.replay --olist-dir data/olist --ledger-dir data/ledger \
		--database-url $(DATABASE_URL) --days $(DAYS) \
		--clickstream-lake $(LAKE_URL) --clickstream-scale $(CLICKSTREAM_SCALE)

extract: ## Land store changes since the last run in the lake's raw zone (JSON Lines)
	$(AWS_RUN_ENV) $(FLOCI_ENV) $(BIN)/python -m retail.extract --database-url $(DATABASE_URL) \
		--lake $(LAKE_URL) --state $(STATE_URL)

load-bronze: ## Load landed store extracts from raw into bronze Parquet (runs bronze doesn't have yet)
	$(AWS_RUN_ENV) $(FLOCI_ENV) $(BIN)/python -m retail.load_bronze --lake $(LAKE_URL)

compact: ## Compact raw web events into bronze Parquet (only days that changed)
	$(AWS_RUN_ENV) $(FLOCI_ENV) $(BIN)/python -m retail.compact --raw $(LAKE_URL)/raw/clickstream --lake $(LAKE_URL)

ingest: extract load-bronze compact ## Raw landing, then bronze: store extracts and web events
	@$(MAKE) --no-print-directory monitor

transform: ## Build and test silver and gold with dbt (data/warehouse/retail.duckdb)
	mkdir -p $(dir $(WAREHOUSE_PATH))
	rm -f $(DBT_DIR)/target/run_results.json
	$(AWS_RUN_ENV) $(FLOCI_ENV) $(DBT_ENV) $(BIN)/dbt build --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR); \
	status=$$?; $(REGION_ENV) $(FLOCI_ENV) $(BIN)/python -m retail.ops record-dbt --lake $(LAKE_URL) \
		--run-results $(DBT_DIR)/target/run_results.json --manifest $(DBT_DIR)/target/manifest.json \
		--warehouse $(WAREHOUSE_PATH) --exit-code $$status; exit $$status
	@$(MAKE) --no-print-directory monitor

publish: ## Copy silver and gold to the lake as Parquet; on S3 also register them in the Glue catalog
	$(AWS_RUN_ENV) $(FLOCI_ENV) $(BIN)/python -m retail.publish --warehouse $(WAREHOUSE_PATH) \
		--lake $(LAKE_URL) $(if $(ON_AWS)$(FLOCI),--catalog-database $(CATALOG_DATABASE))
	@$(MAKE) --no-print-directory monitor

monitor: ## Roll the recorded steps up into executions (on S3 also tables in the data_ops catalog)
	$(AWS_RUN_ENV) $(FLOCI_ENV) $(BIN)/python -m retail.ops summarize --lake $(LAKE_URL) \
		$(if $(ON_AWS)$(FLOCI),--ops-database $(OPS_DATABASE))

athena-check: ## On AWS: the reconciliation totals computed by Athena (compare with the warehouse)
	@test -n "$(ON_AWS)" || { echo "Athena runs on AWS only: make athena-check ON_AWS=1"; exit 1; }
	$(AWS_RUN_ENV) $(BIN)/python -m retail.athena --workgroup $(ATHENA_WORKGROUP) --database $(CATALOG_DATABASE)

floci-up: ## Start Floci, the local AWS emulator, on port 4566 (data kept in data/floci)
	mkdir -p data/floci
	@docker start floci >/dev/null 2>&1 || docker run -d --name floci -p 127.0.0.1:4566:4566 \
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
	$(TERRAFORM) -chdir=$(TF_AWS_BOOTSTRAP) init -input=false -backend=false -upgrade=false
	$(TERRAFORM) -chdir=$(TF_AWS_BOOTSTRAP) validate
	$(TERRAFORM) -chdir=$(TF_AWS) init -input=false -backend=false -upgrade=false
	$(TERRAFORM) -chdir=$(TF_AWS) validate

# --- Real AWS ------------------------------------------------------------------------
# Order: aws-login, then aws-bootstrap once, then aws-plan and aws-apply.
# apply and destroy always stop for you to type "yes".

aws-login: tools ## Sign the AWS CLI in with your console login (opens the browser) and set up Terraform's profile
	$(AWS) login --profile $(AWS_LOGIN_PROFILE) --region $(AWS_REGION)
	$(AWS) configure set region $(AWS_REGION) --profile $(AWS_TF_PROFILE)
	$(AWS) configure set credential_process \
		"$(AWS) configure export-credentials --profile $(AWS_LOGIN_PROFILE) --format process" \
		--profile $(AWS_TF_PROFILE)
	@$(MAKE) --no-print-directory aws-whoami

aws-logout: ## Delete the cached AWS credentials on this machine
	$(AWS) logout --profile $(AWS_LOGIN_PROFILE)

aws-whoami: ## Show which AWS account and identity Terraform will use
	@$(AWS) sts get-caller-identity --profile $(AWS_TF_PROFILE) --output table

aws-bootstrap: tools ## Once: create the S3 bucket that keeps Terraform's state for the aws environment
	$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS_BOOTSTRAP) init -input=false
	$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS_BOOTSTRAP) apply -input=false

# The state bucket's name holds the account ID, so the backend is set at init
aws-init: tools
	@bucket="$(AWS_STATE_BUCKET)"; \
	[ -n "$$bucket" ] || bucket=$$($(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS_BOOTSTRAP) output -raw state_bucket) || { \
		echo "No state bucket yet: run make aws-bootstrap first"; exit 1; }; \
	$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS) init -input=false -reconfigure \
		-backend-config="bucket=$$bucket" -backend-config="region=$(AWS_REGION)"

# aws-plan saves the plan; aws-apply runs exactly that file, so what changes is
# what you reviewed. Terraform refuses a saved plan if AWS or the state moved on
# since; then plan again.
TF_AWS_PLAN := aws.tfplan

aws-plan: aws-init ## Show what Terraform would change on AWS and save that plan (changes nothing)
	@$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS) plan -input=false -detailed-exitcode -out=$(TF_AWS_PLAN); \
	case $$? in \
		0) rm -f $(TF_AWS)/$(TF_AWS_PLAN); echo "Nothing to apply: AWS matches the code." ;; \
		2) echo "Plan saved. Review it above, then run make aws-apply to carry out exactly this plan." ;; \
		*) exit 1 ;; \
	esac

aws-apply: aws-init ## Carry out the plan saved by make aws-plan (shows it and asks for "yes" first)
	@test -f $(TF_AWS)/$(TF_AWS_PLAN) || { echo "No saved plan: run make aws-plan first"; exit 1; }
	$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS) show $(TF_AWS_PLAN)
	@read -p "Apply exactly this plan? Only 'yes' will be accepted: " answer; [ "$$answer" = yes ] || { echo "Cancelled."; exit 1; }
	$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS) apply -input=false $(TF_AWS_PLAN)
	rm -f $(TF_AWS)/$(TF_AWS_PLAN)

# Two steps, each asking for "yes": lift the deletion protection, then delete
aws-destroy: aws-init ## Delete the retail storage on AWS, with its data (asks for "yes" twice)
	$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS) apply -input=false -var allow_destroy=true
	$(AWS_TF_ENV) $(TERRAFORM) -chdir=$(TF_AWS) destroy -input=false -var allow_destroy=true

# --- The runtime on AWS: the VM and the store database ---------------------------
# Created by make aws-apply (module retail_runtime). Nothing on it has an open
# port: these targets go through Systems Manager with your CLI login, so they
# need make aws-login, and make tools for the Session Manager plugin.
RUNTIME_NAME ?= retail-runtime
STORE_DB := $(RUNTIME_NAME)-store
AWS_ME = $(AWS) --profile $(AWS_LOGIN_PROFILE) --region $(AWS_REGION)
VM_ID = $(AWS_ME) ec2 describe-instances --output text --query 'Reservations[0].Instances[0].InstanceId' \
	--filters Name=tag:Name,Values=$(RUNTIME_NAME) Name=instance-state-name,Values=pending,running,stopping,stopped
# Sets id to the VM's instance ID, or stops the recipe if there's no VM
FIND_VM = id=$$($(VM_ID)) && [ -n "$$id" ] && [ "$$id" != None ] || { \
	echo "No $(RUNTIME_NAME) VM (signed in? make aws-login; created? make aws-apply)"; exit 1; }
VM_STATE = $(AWS_ME) ec2 describe-instances --output text --query 'Reservations[0].Instances[0].State.Name' --instance-ids
DB_STATE = $(AWS_ME) rds describe-db-instances --db-instance-identifier $(STORE_DB) --output text \
	--query 'DBInstances[0].DBInstanceStatus'
# The CLI looks for session-manager-plugin on PATH
SSM_SESSION = PATH=$(TOOLS_BIN):$$PATH $(AWS_ME) ssm start-session --target

vm-shell: ## Open a shell on the runtime VM (Systems Manager, no SSH)
	@$(FIND_VM); $(SSM_SESSION) $$id

vm-airflow-ui: ## Airflow on the VM at http://localhost:8080 (keeps running; Ctrl+C to stop)
	@$(FIND_VM); $(SSM_SESSION) $$id --document-name AWS-StartPortForwardingSession \
		--parameters portNumber=8080,localPortNumber=8080

vm-superset: ## Superset on the VM at http://localhost:8088 (keeps running; Ctrl+C to stop)
	@$(FIND_VM); $(SSM_SESSION) $$id --document-name AWS-StartPortForwardingSession \
		--parameters portNumber=8088,localPortNumber=8088

project-status: ## Show whether the VM and the store database are running
	@$(FIND_VM); echo "VM $$id: $$($(VM_STATE) $$id)"
	@echo "Store database $(STORE_DB): $$($(DB_STATE))"

# Pausing stops the VM and the database: compute stops being charged; the disks
# and the database storage still are (about $$5 a month). AWS starts a stopped
# database again after 7 days, so run project-pause again by then.
project-pause: ## Stop the VM and the store database (pipeline and dashboards pause; data is kept)
	@$(FIND_VM); echo "Stopping the VM $$id..."; \
	$(AWS_ME) ec2 stop-instances --instance-ids $$id >/dev/null && \
	$(AWS_ME) ec2 wait instance-stopped --instance-ids $$id
	@state=$$($(DB_STATE)); case $$state in \
		available) echo "Stopping the store database..."; \
			$(AWS_ME) rds stop-db-instance --db-instance-identifier $(STORE_DB) >/dev/null ;; \
		stopped|stopping) echo "The store database is already $$state." ;; \
		*) echo "The store database is $$state and can't be stopped now: run make project-pause again in a few minutes."; exit 1 ;; \
	esac
	@echo "Paused. AWS restarts a stopped database after 7 days: run make project-pause again by then."

project-resume: ## Start the store database, then the VM (Airflow and Superset start with it)
	@state=$$($(DB_STATE)); case $$state in \
		stopped) echo "Starting the store database (a few minutes)..."; \
			$(AWS_ME) rds start-db-instance --db-instance-identifier $(STORE_DB) >/dev/null ;; \
		*) echo "The store database is $$state." ;; \
	esac
	@$(AWS_ME) rds wait db-instance-available --db-instance-identifier $(STORE_DB)
	@$(FIND_VM); echo "Starting the VM $$id..."; \
	$(AWS_ME) ec2 start-instances --instance-ids $$id >/dev/null && \
	$(AWS_ME) ec2 wait instance-running --instance-ids $$id && echo "Running."

test-dags: ## Check the Airflow DAGs in their own virtualenv (Airflow pinned with its constraints)
	$(UV) venv -q --allow-existing --python 3.12 $(AIRFLOW_VENV)
	$(UV) pip install -q --python $(AIRFLOW_VENV)/bin/python "apache-airflow==$(AIRFLOW_VERSION)" pytest pyyaml \
		--constraint https://raw.githubusercontent.com/apache/airflow/constraints-$(AIRFLOW_VERSION)/constraints-3.12.txt
	$(AIRFLOW_VENV)/bin/pytest -q platform/airflow/tests

tools: ## Download kind, kubectl, helm, terraform, the AWS CLI and its Session Manager plugin (pinned, verified) into .tools/bin
	@KIND_VERSION=$(KIND_VERSION) KUBECTL_VERSION=$(KUBECTL_VERSION) HELM_VERSION=$(HELM_VERSION) \
		TERRAFORM_VERSION=$(TERRAFORM_VERSION) AWSCLI_VERSION=$(AWSCLI_VERSION) \
		SSM_PLUGIN_VERSION=$(SSM_PLUGIN_VERSION) TOOLS_BIN=$(TOOLS_BIN) platform/scripts/install-tools.sh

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

# Airflow on the real AWS lake (make airflow-up ON_AWS=1): Airflow signs in with
# its own `aws login` session, kept in data/aws/, which the cluster already
# shares. Your ~/.aws stays on your Mac. The session lasts up to 12 hours; when
# runs start failing with an expired token, run make airflow-aws-login again
# (no redeploy needed).
AIRFLOW_AWS_PROFILE ?= portfolio-airflow
AIRFLOW_AWS_DIR := $(CURDIR)/data/aws
AIRFLOW_AWS_VALUES := data/airflow/aws-values.yaml
POD_DATA := /opt/retail/data

airflow-aws-login: tools ## Sign Airflow in to AWS (browser); its session lives in data/aws, not ~/.aws
	mkdir -p $(AIRFLOW_AWS_DIR)/login/cache
	AWS_CONFIG_FILE=$(AIRFLOW_AWS_DIR)/config AWS_LOGIN_CACHE_DIRECTORY=$(AIRFLOW_AWS_DIR)/login/cache \
		$(AWS) login --profile $(AIRFLOW_AWS_PROFILE) --region $(AWS_REGION)
	@AWS_CONFIG_FILE=$(AIRFLOW_AWS_DIR)/config AWS_LOGIN_CACHE_DIRECTORY=$(AIRFLOW_AWS_DIR)/login/cache \
		$(AWS) sts get-caller-identity --profile $(AIRFLOW_AWS_PROFILE) --query Arn --output text

# The settings Airflow needs on AWS, added to values.yaml as extra environment
$(AIRFLOW_AWS_VALUES): FORCE
	@mkdir -p $(dir $@)
	@printf '%s\n' \
		'# Generated by make airflow-up ON_AWS=1' \
		'extraEnv: |' \
		'  - {name: RETAIL_LAKE_URL, value: "$(LAKE_URL)"}' \
		'  - {name: RETAIL_STATE_URL, value: "$(STATE_URL)"}' \
		'  - {name: RETAIL_CATALOG_DATABASE, value: "$(CATALOG_DATABASE)"}' \
		'  - {name: AWS_PROFILE, value: "$(AIRFLOW_AWS_PROFILE)"}' \
		'  - {name: AWS_CONFIG_FILE, value: "$(POD_DATA)/aws/config"}' \
		'  - {name: AWS_SHARED_CREDENTIALS_FILE, value: "$(POD_DATA)/aws/credentials"}' \
		'  - {name: AWS_LOGIN_CACHE_DIRECTORY, value: "$(POD_DATA)/aws/login/cache"}' \
		'  - {name: AWS_DEFAULT_REGION, value: "$(AWS_REGION)"}' > $@

FORCE:

airflow-up: airflow-image $(if $(ON_AWS),$(AIRFLOW_AWS_VALUES)) ## Deploy (or redeploy) Airflow; ON_AWS=1 runs it on the AWS lake
	@$(if $(ON_AWS),test -s $(AIRFLOW_AWS_DIR)/config || { echo "Airflow isn't signed in to AWS: run make airflow-aws-login first"; exit 1; })
	@docker network connect kind retail-db 2>/dev/null || true  # the store, reachable as retail-db
	@docker network connect kind floci 2>/dev/null || true  # Floci, if running, as floci
	@# finished setup jobs can't be changed: remove them so this deploy runs them again
	@$(KUBECTL) delete job --namespace $(AIRFLOW_NS) --ignore-not-found \
		airflow-run-airflow-migrations airflow-create-user >/dev/null 2>&1 || true
	$(HELM) repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
	$(HELM) upgrade --install airflow apache-airflow/airflow --version $(AIRFLOW_CHART_VERSION) \
		--namespace $(AIRFLOW_NS) --create-namespace -f platform/airflow/values.yaml \
		$(if $(ON_AWS),-f $(AIRFLOW_AWS_VALUES)) \
		--set-string images.airflow.tag=$(lastword $(subst :, ,$(AIRFLOW_IMAGE))) \
		--wait --timeout 15m
	@echo "Airflow is up$(if $(ON_AWS), on the AWS lake ($(LAKE_URL))). Run 'make airflow-ui' and open http://localhost:8080 (admin / admin)."

airflow-down: ## Remove Airflow from the cluster (the cluster and data/ are kept)
	$(HELM) uninstall airflow --namespace $(AIRFLOW_NS)

airflow-ui: ## Open the Airflow UI on http://localhost:8080 (keeps running; Ctrl+C to stop)
	$(KUBECTL) port-forward svc/airflow-api-server 8080:8080 --namespace $(AIRFLOW_NS)

# The run ID of the last `make airflow-trigger`, for `make airflow-wait`
AIRFLOW_LAST_RUN := data/airflow/last-run-id

airflow-wait: ## Wait for the run the last airflow-trigger started (fails if it fails)
	@test -s $(AIRFLOW_LAST_RUN) || { echo "No triggered run to wait for: make airflow-trigger"; exit 1; }
	RUN_ID=$$(cat $(AIRFLOW_LAST_RUN)) KUBECTL=$(KUBECTL) AIRFLOW_NS=$(AIRFLOW_NS) \
		platform/airflow/scripts/wait-for-run.sh

airflow-trigger: ## Run the retail pipeline for the next simulated day now
	@pod=$$($(KUBECTL) get pod --namespace $(AIRFLOW_NS) -l component=scheduler -o name | head -1); \
	for i in $$(seq 1 24); do \
		$(KUBECTL) exec --namespace $(AIRFLOW_NS) $$pod -c scheduler -- \
			airflow dags unpause retail_daily >/dev/null 2>&1 && break; \
		echo "Waiting for Airflow to load the DAG..."; sleep 5; \
	done; \
	run_id=manual__$$(date -u +%Y-%m-%dT%H:%M:%SZ); \
	$(KUBECTL) exec --namespace $(AIRFLOW_NS) $$pod -c scheduler -- \
		airflow dags trigger retail_daily --run-id $$run_id && \
	mkdir -p $(dir $(AIRFLOW_LAST_RUN)) && echo $$run_id > $(AIRFLOW_LAST_RUN)

# --- BI prototype: Superset on the gold layer ---------------------------------------
SUPERSET_VERSION ?= 6.1.0
BI_DIR := scenarios/01-retail-ecommerce/bi
BI_DATA := data/bi
# Superset reads this copy of gold, never the warehouse Airflow rebuilds every hour
BI_SNAPSHOT := $(BI_DATA)/retail.duckdb
# With ON_AWS=1 the same dashboards read gold from the lake through Athena, in the
# retail workgroup (make publish ON_AWS=1 first). Superset signs in with your
# CLI login: ~/.aws is shared with the container, and boto3 refreshes the
# short-lived credentials like the CLI does, for up to 12 hours.
BI_DATABASE_URI = $(if $(ON_AWS),awsathena+rest://@athena.$(AWS_REGION).amazonaws.com:443/$(CATALOG_DATABASE)?work_group=$(ATHENA_WORKGROUP),duckdb:////app/bi/retail.duckdb)
BI_SCHEMA = $(if $(ON_AWS),$(CATALOG_DATABASE),gold)
BI_AWS_ARGS = $(if $(ON_AWS),-v $(HOME)/.aws:/aws -e AWS_CONFIG_FILE=/aws/config \
	-e AWS_SHARED_CREDENTIALS_FILE=/aws/credentials -e AWS_LOGIN_CACHE_DIRECTORY=/aws/login/cache \
	-e AWS_PROFILE=$(AWS_LOGIN_PROFILE) -e AWS_DEFAULT_REGION=$(AWS_REGION))

bi-snapshot: ## Copy the gold tables into data/bi/retail.duckdb for Superset
	$(BIN)/python -m retail.bi snapshot --warehouse $(WAREHOUSE_PATH) --out $(BI_SNAPSHOT)

bi-bundle: bi-snapshot ## Generate the Superset dashboards bundle from bi/measures.yml and bi/dashboards.yml
	$(BIN)/python -m retail.bi bundle --bi-dir $(BI_DIR) --snapshot $(BI_SNAPSHOT) \
		--database-uri '$(BI_DATABASE_URI)' --schema $(BI_SCHEMA) --out $(BI_DATA)/bundle.zip

bi-image: ## Build the Superset image, with the pipeline's DuckDB version
	docker build -f platform/superset/Dockerfile --build-arg SUPERSET_VERSION=$(SUPERSET_VERSION) \
		--build-arg DUCKDB_VERSION=$$($(BIN)/python -c "import duckdb; print(duckdb.__version__)") \
		-t retail-superset:$(SUPERSET_VERSION) .

bi-up: bi-image bi-bundle ## Start Superset on http://localhost:8088 (admin / admin) with the retail dashboards
	mkdir -p data/superset && chmod a+rwx data/superset
	@test -s data/superset/secret_key || $(BIN)/python -c "import secrets; print(secrets.token_urlsafe(42))" > data/superset/secret_key
	@docker rm -f superset >/dev/null 2>&1 || true
	docker run -d --name superset -p 127.0.0.1:8088:8088 \
		-e SUPERSET_SECRET_KEY="$$(cat data/superset/secret_key)" \
		-v $(CURDIR)/data/superset:/app/superset_home -v $(CURDIR)/$(BI_DATA):/app/bi:ro \
		$(BI_AWS_ARGS) retail-superset:$(SUPERSET_VERSION)
	@for i in $$(seq 1 60); do curl -sf http://localhost:8088/health >/dev/null && break; sleep 2; done
	docker exec superset superset db upgrade
	@docker exec superset superset fab create-admin --username admin --firstname Admin \
		--lastname Local --email admin@localhost --password admin || true
	docker exec superset superset init
	docker exec superset python /app/bi-tools/import_bundle.py /app/bi/bundle.zip
	@echo "Superset is up: http://localhost:8088 (admin / admin), dashboards under 'Retail'$(if $(ON_AWS), reading gold through Athena)."

bi-refresh: bi-bundle ## Refresh the dashboards with the latest gold (Superset keeps running)
	docker exec superset python /app/bi-tools/import_bundle.py /app/bi/bundle.zip

bi-check: ## Run every dashboard chart through Superset and report its result
	docker exec superset python /app/bi-tools/check_dashboards.py $(BI_CHECK_ARGS)

bi-down: ## Stop Superset (dashboards and users stay in data/superset)
	docker rm -f superset
