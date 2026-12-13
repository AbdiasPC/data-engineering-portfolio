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
# (Airflow uses its DAG run instead). See platform/dataplat/src/dataplat/ops.py.
ifndef DATAPLAT_EXECUTION_ID
DATAPLAT_EXECUTION_ID := make-$(shell date -u +%Y%m%dT%H%M%S)-$(shell od -An -N3 -tx1 /dev/urandom | tr -d ' \n')
endif
export DATAPLAT_EXECUTION_ID
export DATAPLAT_ORCHESTRATOR ?= make
export DATAPLAT_PROJECT ?= retail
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
# Monitoring tables of every domain (retail_executions, ...) and the platform's costs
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
.PHONY: vm-run vm-deploy vm-logins vm-replay-restart alerts-subscribe alerts-unsubscribe alerts-status
.PHONY: bi-check
.PHONY: tools test-dags platform-check runtime-env runtime-up runtime-bi runtime-down runtime-ps runtime-logins
.PHONY: airflow-trigger airflow-wait airflow-task runtime-replay-restart

# terraform, the AWS CLI and its Session Manager plugin are downloaded into the
# repository by `make tools`, at these versions, and every target uses those copies
TERRAFORM_VERSION ?= v1.17.3
# 2.32.0 or later is needed for `aws login`
AWSCLI_VERSION ?= 2.43.4
# The AWS CLI's plugin for Systems Manager sessions (make vm-shell and friends)
SSM_PLUGIN_VERSION ?= 1.2.896.0
TOOLS_BIN := $(CURDIR)/.tools/bin
# Called by full path: macOS ships make 3.81, which runs simple commands with
# its original PATH and would miss tools added to it here.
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
AIRFLOW_VENV := .venv-airflow

setup: ## Create .venv (Python version in .python-version) and download terraform, the AWS CLI and its Session Manager plugin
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
	$(AWS_RUN_ENV) $(BIN)/python -m dataplat.athena --workgroup $(ATHENA_WORKGROUP) --database $(CATALOG_DATABASE)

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
# The alerts (module retail_alerts): an SNS topic and an alarm for a quiet pipeline
ALERTS_ALARM := retail-pipeline-quiet
ALERTS_TOPIC = arn:aws:sns:$(AWS_REGION):$$($(AWS_ME) sts get-caller-identity --query Account --output text):retail-alerts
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
	@echo "Silencing the alarm for a quiet pipeline while paused..."; \
	$(AWS_ME) cloudwatch disable-alarm-actions --alarm-names $(ALERTS_ALARM)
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
	@$(AWS_ME) cloudwatch enable-alarm-actions --alarm-names $(ALERTS_ALARM) && echo "Alerts on."

# The address isn't stored in the repository (it is public). AWS emails a
# confirmation link; nothing is sent there until it is clicked.
alerts-subscribe: ## Email the alerts to EMAIL=you@example.com (then confirm the link AWS sends)
	@test -n "$(EMAIL)" || { echo "Usage: make alerts-subscribe EMAIL=you@example.com"; exit 1; }
	@$(AWS_ME) sns subscribe --topic-arn "$(ALERTS_TOPIC)" --protocol email \
		--notification-endpoint "$(EMAIL)" --output text --query SubscriptionArn >/dev/null && \
	echo "Check $(EMAIL) for the email from AWS Notifications and click Confirm subscription."

alerts-unsubscribe: ## Stop emailing the alerts to EMAIL=you@example.com
	@test -n "$(EMAIL)" || { echo "Usage: make alerts-unsubscribe EMAIL=you@example.com"; exit 1; }
	@arn=$$($(AWS_ME) sns list-subscriptions-by-topic --topic-arn "$(ALERTS_TOPIC)" --output text \
		--query "Subscriptions[?Endpoint=='$(EMAIL)'].SubscriptionArn | [0]"); \
	case "$$arn" in \
		arn:*) $(AWS_ME) sns unsubscribe --subscription-arn "$$arn" && echo "$(EMAIL) unsubscribed." ;; \
		PendingConfirmation) echo "$(EMAIL) never confirmed: AWS drops the request after 3 days." ;; \
		*) echo "$(EMAIL) isn't subscribed."; exit 1 ;; \
	esac

alerts-status: ## Show the alarm's state and who the alerts go to
	@$(AWS_ME) cloudwatch describe-alarms --alarm-names $(ALERTS_ALARM) --output text \
		--query 'MetricAlarms[0].[StateValue,ActionsEnabled,StateReason]'
	@$(AWS_ME) sns list-subscriptions-by-topic --topic-arn "$(ALERTS_TOPIC)" --output text \
		--query 'Subscriptions[].[Endpoint,SubscriptionArn]'

test-dags: ## Check the Airflow DAGs in their own virtualenv (Airflow pinned with its constraints)
	$(UV) venv -q --allow-existing --python 3.12 $(AIRFLOW_VENV)
	$(UV) pip install -q --python $(AIRFLOW_VENV)/bin/python "apache-airflow==$(AIRFLOW_VERSION)" pytest pyyaml \
		--constraint https://raw.githubusercontent.com/apache/airflow/constraints-$(AIRFLOW_VERSION)/constraints-3.12.txt
	$(AIRFLOW_VENV)/bin/pytest -q platform/airflow/tests

tools: ## Download terraform, the AWS CLI and its Session Manager plugin (pinned, verified) into .tools/bin
	@TERRAFORM_VERSION=$(TERRAFORM_VERSION) AWSCLI_VERSION=$(AWSCLI_VERSION) \
		SSM_PLUGIN_VERSION=$(SSM_PLUGIN_VERSION) TOOLS_BIN=$(TOOLS_BIN) platform/scripts/install-tools.sh

platform-check: ## Check that Docker, with Compose v2, is installed and running
	@command -v docker >/dev/null || { echo "Docker isn't installed: https://docs.docker.com/get-docker/"; exit 1; }
	@docker info >/dev/null 2>&1 || { echo "Docker isn't running: start it"; exit 1; }
	@docker compose version >/dev/null 2>&1 || { echo "Docker Compose v2 is missing"; exit 1; }

# --- The runtime: Airflow and Superset with Docker Compose ---------------------------
# One stack (platform/runtime/compose.yaml), two places:
#   RUNTIME_MODE=aws    on the VM, where make vm-deploy runs it: the account's
#                       lake and state, the store on RDS, the VM's role
#   RUNTIME_MODE=local  CI or a laptop: lake and state in folders under data/,
#                       the store in the retail-db container (make db-up)
RUNTIME_MODE ?= local
RUNTIME_DIR := data/runtime
COMPOSE = docker compose -f platform/runtime/compose.yaml --env-file $(RUNTIME_DIR)/runtime.env
AIRFLOW_SERVICES := airflow-apiserver airflow-scheduler airflow-dag-processor
AIRFLOW_EXEC = $(COMPOSE) exec -T airflow-scheduler airflow
# Superset gets the pipeline's DuckDB (from uv.lock), to open what dbt writes
DUCKDB_VERSION := $(shell awk '/^name = "duckdb"$$/ {getline; gsub(/[^0-9.]/, ""); print; exit}' uv.lock)
# One-off pipeline commands in the Airflow image, with data/ and the BI specs
BI_DIR := scenarios/01-retail-ecommerce/bi
PIPELINE_RUN = $(COMPOSE) run --rm --no-deps -v $(CURDIR)/$(BI_DIR):/opt/retail/bi:ro \
	--entrypoint /opt/pipeline/bin/python airflow-scheduler
# The dashboards read gold through Athena on AWS, or a DuckDB copy of it locally.
# catalog_name: PyAthena asks for "awsdatacatalog" by default, and IAM compares
# the catalog's ARN case-sensitively, so name it as the VM's role allows it.
BI_DATABASE_URI = $(if $(filter aws,$(RUNTIME_MODE)),awsathena+rest://@athena.$(AWS_REGION).amazonaws.com:443/$(CATALOG_DATABASE)?work_group=$(ATHENA_WORKGROUP)&catalog_name=AwsDataCatalog,duckdb:////app/bi/retail.duckdb)
BI_SCHEMA = $(if $(filter aws,$(RUNTIME_MODE)),$(CATALOG_DATABASE),gold)

runtime-env:
	@mkdir -p data/airflow/logs data/bi data/superset
	@chmod a+rwx data/superset  # Superset runs as its own user
	@DUCKDB_VERSION=$(DUCKDB_VERSION) AWS_REGION=$(AWS_REGION) \
		platform/runtime/write-env.sh $(RUNTIME_MODE) $(RUNTIME_DIR)

runtime-up: platform-check runtime-env ## Build and start Airflow (RUNTIME_MODE=aws on the VM); the DAG then runs every hour
	$(COMPOSE) build --quiet airflow-init
	$(COMPOSE) up --detach --wait $(AIRFLOW_SERVICES)
	@# locally, tasks reach the store container by name
	@$(if $(filter local,$(RUNTIME_MODE)),docker network connect retail_default retail-db 2>/dev/null || true)
	@for dag in retail_daily platform_costs; do for i in $$(seq 1 24); do \
		$(AIRFLOW_EXEC) dags unpause $$dag >/dev/null 2>&1 && break; \
		echo "Waiting for Airflow to load $$dag..."; sleep 5; \
	done; done
	@echo "Airflow is up ($(RUNTIME_MODE)); retail_daily and platform_costs are unpaused. UI: http://localhost:8080 (make runtime-logins)."

runtime-bi: platform-check runtime-env ## Start Superset with the retail dashboards (after the first run has built the warehouse)
	@test -s data/warehouse/retail.duckdb || { echo "No warehouse yet: make airflow-trigger airflow-wait first"; exit 1; }
	$(PIPELINE_RUN) -m retail.bi snapshot --warehouse /opt/retail/data/warehouse/retail.duckdb \
		--out /opt/retail/data/bi/retail.duckdb
	$(PIPELINE_RUN) -m retail.bi bundle --bi-dir /opt/retail/bi --snapshot /opt/retail/data/bi/retail.duckdb \
		--database-uri '$(BI_DATABASE_URI)' --schema $(BI_SCHEMA) --out /opt/retail/data/bi/bundle.zip
	$(COMPOSE) up --detach --build --wait superset
	$(COMPOSE) exec -T superset superset db upgrade
	@$(COMPOSE) exec -T superset sh -c 'superset fab create-admin --username admin --firstname Admin \
		--lastname Retail --email admin@localhost --password "$$SUPERSET_ADMIN_PASSWORD"' >/dev/null 2>&1 || true
	$(COMPOSE) exec -T superset superset init
	$(COMPOSE) exec -T superset python /app/bi-tools/import_bundle.py /app/bi/bundle.zip
	@echo "Superset is up: http://localhost:8088 (make runtime-logins), dashboards under 'Retail'."

runtime-down: ## Stop Airflow and Superset (data/, run history and dashboards are kept)
	$(COMPOSE) down

runtime-ps: ## Show the runtime's containers and their health
	$(COMPOSE) ps

runtime-logins: ## Show the Airflow and Superset admin logins (generated once, kept in data/runtime)
	@test -s $(RUNTIME_DIR)/secrets.env || { echo "No runtime yet: make runtime-up"; exit 1; }
	@echo "Airflow  http://localhost:8080  admin / $$(sed -n 's/^AIRFLOW_ADMIN_PASSWORD=//p' $(RUNTIME_DIR)/secrets.env)"
	@echo "Superset http://localhost:8088  admin / $$(sed -n 's/^SUPERSET_ADMIN_PASSWORD=//p' $(RUNTIME_DIR)/secrets.env)"

# The run ID of the last `make airflow-trigger`, for `make airflow-wait`
AIRFLOW_LAST_RUN := data/airflow/last-run-id

airflow-trigger: ## Run the retail pipeline for the next simulated day now
	@run_id=manual__$$(date -u +%Y-%m-%dT%H:%M:%SZ); \
	$(AIRFLOW_EXEC) dags trigger retail_daily --run-id $$run_id >/dev/null && \
	mkdir -p $(dir $(AIRFLOW_LAST_RUN)) && echo $$run_id > $(AIRFLOW_LAST_RUN) && echo "Started $$run_id"

airflow-wait: ## Wait for the run the last airflow-trigger started (fails if it fails)
	@test -s $(AIRFLOW_LAST_RUN) || { echo "No triggered run to wait for: make airflow-trigger"; exit 1; }
	@RUN_ID=$$(cat $(AIRFLOW_LAST_RUN)) AIRFLOW="$(AIRFLOW_EXEC)" platform/airflow/scripts/wait-for-run.sh

airflow-task: ## Run one task of retail_daily on its own, e.g. TASK=build_warehouse (not recorded as a run)
	@test -n "$(TASK)" || { echo "Which task? make airflow-task TASK=build_warehouse"; exit 1; }
	$(AIRFLOW_EXEC) tasks test retail_daily $(TASK)

# Pauses the DAG and waits out a running run, so nothing writes while the
# lake and the store are reset (retail/restart.py); unpauses it when done, or
# when it fails (running it again is safe)
RESTART_WARNING := This deletes the lake (all but ops/, the run history), the watermarks, \
the lake's Glue tables, the warehouse and the replay ledger, and reloads the store from Olist.
runtime-replay-restart: ## Start the replay over from day 1 (deletes what the pipeline built; CONFIRM=yes)
	@test "$(CONFIRM)" = yes || { echo "$(RESTART_WARNING) Run again with CONFIRM=yes."; exit 1; }
	@$(AIRFLOW_EXEC) dags pause retail_daily >/dev/null && echo "retail_daily paused."
	@while $(AIRFLOW_EXEC) dags list-runs retail_daily -o plain 2>/dev/null | \
		awk '$$1 == "retail_daily" && ($$3 == "running" || $$3 == "queued") { found = 1 } END { exit !found }'; do \
		echo "Waiting for the current run to finish..."; sleep 15; \
	done
	@$(PIPELINE_RUN) -m retail.restart --replay-days $(REPLAY_DAYS) --seed $(SEED); status=$$?; \
	$(AIRFLOW_EXEC) dags unpause retail_daily >/dev/null && echo "retail_daily unpaused."; exit $$status

bi-check: ## Run every dashboard chart through Superset and report its result
	$(COMPOSE) exec -T superset python /app/bi-tools/check_dashboards.py $(BI_CHECK_ARGS)

# --- Operating the VM from your machine ------------------------------------------------
# Commands run on the VM through Systems Manager, as ssm-user, in a clone of this
# (public) repository; the first one clones it. Needs make aws-login.
VM_REPO := /srv/portfolio
VM_REPO_URL ?= https://github.com/AbdiasPC/data-engineering-portfolio.git
VM_REF ?= main

# CMD reaches the script through the environment, so its quotes stay as typed
vm-run: export VM_CMD = $(CMD)
vm-run: ## Run CMD in the repository on the VM, e.g. make vm-run CMD='make runtime-ps'
	@test -n "$$VM_CMD" || { echo "What to run? make vm-run CMD='make runtime-ps'"; exit 1; }
	@$(FIND_VM); AWS="$(AWS_ME)" VM_REPO=$(VM_REPO) VM_REPO_URL=$(VM_REPO_URL) \
		platform/runtime/vm-run.sh $$id "$$VM_CMD"

vm-deploy: ## Check out VM_REF (default main) on the VM and (re)start Airflow and Superset there
	@$(MAKE) --no-print-directory vm-run CMD='git fetch --quiet origin && git checkout --quiet --detach origin/$(VM_REF) \
		&& make runtime-up RUNTIME_MODE=aws && { make runtime-bi RUNTIME_MODE=aws || echo "Superset starts after the first run"; }'

vm-replay-restart: ## Start the replay on AWS over from day 1 (asks for "yes"; see runtime-replay-restart)
	@echo "$(RESTART_WARNING)"; echo "On AWS: the S3 lake, the etl_control table and the RDS store."
	@read -p "Start the replay over? Only 'yes' will be accepted: " answer; [ "$$answer" = yes ] || { echo "Cancelled."; exit 1; }
	@$(MAKE) --no-print-directory vm-run CMD='make runtime-replay-restart RUNTIME_MODE=aws CONFIRM=yes'

vm-logins: ## Show the admin logins for Airflow and Superset on the VM
	@$(MAKE) --no-print-directory vm-run CMD='make runtime-logins'
