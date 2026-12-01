.PHONY: up down logs ps test test-spark package submit stage lake-ls

JAVA17 ?= /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
DATAPROC_SSH = gcloud compute ssh $${CITYFLOW_DATAPROC_HOST:-nyu-dataproc-m} \
	--zone=$${CITYFLOW_DATAPROC_ZONE:-us-central1-f} --tunnel-through-iap --quiet

# Local Docker stack (run `cp .env.example .env` first)
up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

# Tests
test:
	.venv/bin/pytest

test-spark:
	JAVA_HOME=$(JAVA17) .venv/bin/pytest -m spark

# Dataproc (see docs/dataproc.md)
package:
	scripts/dataproc/package.sh

submit:  # make submit JOB=cityflow.batch.clean_trips ARGS="--service green --year 2024 --month 1"
	scripts/dataproc/submit.sh $(JOB) $(ARGS)

stage:  # make stage SERVICE=green START=2024-01 END=2024-03
	scripts/dataproc/stage_raw.sh $(SERVICE) $(START) $(END)

lake-ls:
	$(DATAPROC_SSH) --command='hdfs dfs -ls -R $${CITYFLOW_DATAPROC_LAKE:-/user/na4132_nyu_edu/cityflow}'
