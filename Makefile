COMPOSE_FILE = docker-compose.yml
DATE ?= $(shell date -u +%F)
BATCH_ID ?= backfill_$(shell date -u +%Y%m%dT%H%M%S)

.PHONY: up down logs init-airflow test lint trigger trigger-backfill

up:
	docker compose -f $(COMPOSE_FILE) up -d --build zookeeper kafka postgres kafka-ui metabase
	docker compose -f $(COMPOSE_FILE) up airflow-init
	docker compose -f $(COMPOSE_FILE) up -d airflow-webserver airflow-scheduler

down:
	docker compose -f $(COMPOSE_FILE) down -v

logs:
	docker compose -f $(COMPOSE_FILE) logs -f --tail=200

init-airflow:
	docker compose -f $(COMPOSE_FILE) up airflow-init

test:
	PYTHONPATH=. python -m pytest tests -q

lint:
	PYTHONPATH=. ruff check ingestion lakehouse_spark orchestration/airflow/dags quality scripts spark tests

trigger:
	docker compose -f $(COMPOSE_FILE) exec airflow-webserver airflow dags trigger ecommerce_lakehouse_pipeline

trigger-backfill:
	docker compose -f $(COMPOSE_FILE) exec airflow-webserver airflow dags trigger ecommerce_lakehouse_pipeline --conf '{"target_date":"$(DATE)","batch_id":"$(BATCH_ID)"}'
