.PHONY: help test lint check config build up down ps logs dbt-parse

PYTHON ?= python

help:
	@echo "Comandos disponibles:"
	@echo "  make test       - Ejecutar tests Python"
	@echo "  make lint       - Validar codigo con Ruff"
	@echo "  make check      - Ejecutar tests y Ruff"
	@echo "  make config     - Validar Docker Compose"
	@echo "  make build      - Construir imagenes Docker"
	@echo "  make up         - Iniciar servicios"
	@echo "  make down       - Detener servicios"
	@echo "  make ps         - Ver estado de servicios"
	@echo "  make logs       - Ver logs de Airflow"
	@echo "  make dbt-parse  - Validar proyecto dbt"

test:
	$(PYTHON) -m pytest tests/ -v

lint:
	$(PYTHON) -m ruff check src tests airflow/dags dbt/dbt_service.py

check: lint test

config:
	docker compose config --quiet

build:
	docker compose build

up:
	docker compose up -d

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs --tail=100 airflow-scheduler

dbt-parse:
	docker compose run --rm dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
