.PHONY: install lint format typecheck test check build up down logs smoke clean

install:            ## local dev environment (Python 3.11+)
	pip install -e ".[dev]"

lint:
	ruff check .
	ruff format --check .

format:
	ruff check --fix .
	ruff format .

typecheck:
	mypy

test:               ## unit tests; DAG tests auto-skip if Airflow is not installed
	pytest -m "not integration"

check: lint typecheck test   ## what CI runs (fast job)

build:
	docker compose build

up:                 ## start Airflow at http://localhost:8080
	mkdir -p logs data
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

smoke:              ## trigger the smoke DAG (needs `make up` and a valid GCP key)
	docker compose exec airflow-scheduler airflow dags unpause smoke_config
	docker compose exec airflow-scheduler airflow dags trigger smoke_config

clean:              ## stop and delete the Airflow metadata DB volume
	docker compose down -v
