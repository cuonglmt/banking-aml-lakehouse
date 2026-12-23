.PHONY: up down ps logs smoke-test prepare-sample-data prepare-real-data \
        run-medallion run-iceberg-demos run-benchmark test lint

DOCKER_COMPOSE := docker compose
SPARK_EXEC := $(DOCKER_COMPOSE) exec -T spark
SPARK_SUBMIT := $(SPARK_EXEC) /opt/spark/bin/spark-submit

up:
	$(DOCKER_COMPOSE) up -d --build
	$(DOCKER_COMPOSE) ps

down:
	$(DOCKER_COMPOSE) down -v

ps:
	$(DOCKER_COMPOSE) ps

logs:
	$(DOCKER_COMPOSE) logs --tail=100

smoke-test:
	$(SPARK_SUBMIT) /app/spark_jobs/smoke_test.py

prepare-sample-data:
	$(SPARK_EXEC) python3 /app/scripts/prepare_aml_data.py --mode synthetic --rows 500000

prepare-real-data:
	$(SPARK_EXEC) python3 /app/scripts/prepare_aml_data.py --mode real --input-path /app/data/raw/HI-Medium_Trans.csv

run-medallion:
	$(SPARK_SUBMIT) /app/spark_jobs/bronze_ingest.py
	$(SPARK_SUBMIT) /app/spark_jobs/silver_transform.py
	$(SPARK_SUBMIT) /app/spark_jobs/gold_aggregate.py

run-iceberg-demos:
	$(SPARK_SUBMIT) /app/spark_jobs/iceberg_compliance_demo.py

run-benchmark:
	$(SPARK_SUBMIT) /app/spark_jobs/benchmark_compaction.py

test:
	$(SPARK_EXEC) pytest -v /app/tests

lint:
	$(SPARK_EXEC) ruff check /app
	$(SPARK_EXEC) ruff format --check /app
