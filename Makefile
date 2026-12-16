.PHONY: install lint format typecheck test check build up down logs smoke clean results api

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

# ---------- local results (no cloud) ----------
FILE_DATE ?= 2026-12-15
COHORT ?= 2026-11-09

results:            ## rebuild everything in results/ from the bulk file (~2 min after download)
	mkdir -p data/bulk data/derived
	test -f data/bulk/complaints.csv.zip || curl -sS -o data/bulk/complaints.csv.zip $(shell python -c "from complaintradar.config import Settings; print(Settings().cfpb_bulk_url)")
	python -I scripts/build_local_weekly_agg.py data/bulk/complaints.csv.zip data/derived/weekly_raw_agg.parquet
	python -I scripts/run_backtest.py data/derived/weekly_raw_agg.parquet $(FILE_DATE)
	python -I scripts/run_response_snapshot.py $(COHORT)
	python -I scripts/make_summary_example.py

api:                ## read-only API on the committed results (no cloud): http://127.0.0.1:8000/docs
	CR_API_BACKEND=local uvicorn complaintradar.api.app:app --host 127.0.0.1 --port 8000
