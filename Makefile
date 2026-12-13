.PHONY: run extract normalize dq load test lint docker-up docker-down psql warehouse-psql clean-cache

# local quickstart (pipeline writes to ./raw ./clean ./logs)
run:
	python3 -m agri_etl run

extract:
	python3 -m agri_etl extract

normalize:
	python3 -m agri_etl normalize

dq:
	python3 -m agri_etl dq

load:
	python3 -m agri_etl load

test:
	python3 -m pytest

lint:
	python3 -m ruff check agri_etl tests dags

docker-up:
	cp -n .env.example .env || true
	docker compose up -d --build
	@echo "Airflow UI: http://localhost:8080 (admin/admin) · Grafana: http://localhost:3000 · Prometheus: http://localhost:9090"

docker-down:
	docker compose down

# Airflow's Postgres (metadata)
psql:
	docker compose exec metadb psql -U $${POSTGRES_USER:-airflow}

# analytics warehouse
warehouse-psql:
	docker compose exec warehouse psql -U $${WAREHOUSE_USER:-agri} -d $${WAREHOUSE_DB:-agri}

# force a full re-fetch on next run (politely: only when you mean it)
clean-cache:
	rm -rf raw/
