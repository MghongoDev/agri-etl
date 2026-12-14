PYTHON ?= $(if $(VIRTUAL_ENV),$(VIRTUAL_ENV)/bin/python,$(if $(wildcard .venv/bin/python),.venv/bin/python,python3))

.PHONY: run setup extract normalize dq load test lint docker-up docker-down perms psql warehouse-psql clean-cache

# local quickstart (pipeline writes to ./raw ./clean ./logs)
run:
	@for d in raw clean logs; do \
		if [ -e "$$d" ] && [ ! -w "$$d" ]; then \
			echo "error: $$d/ is not writable by $$(id -un)." >&2; \
			echo "Airflow may have created it as another UID. Run 'make perms'." >&2; \
			exit 1; \
		fi; \
	done
	@$(PYTHON) -c "import yaml, requests, psycopg2, dotenv" 2>/dev/null || { \
		echo "error: missing pipeline dependencies in $(PYTHON)." >&2; \
		echo "Run 'make setup' (or activate your virtualenv and pip install -e '.[dev]')." >&2; \
		exit 1; \
	}
	$(PYTHON) -m agri_etl run

setup:
	python3 -m venv .venv
	.venv/bin/python -m pip install --upgrade pip
	.venv/bin/python -m pip install -e ".[dev]"

# Repair ownership after an older Airflow stack created these dirs as UID 50000.
perms:
	@if docker compose version >/dev/null 2>&1; then \
		docker compose run --rm --no-deps --user 0 --entrypoint chown airflow-init \
			-R $(shell id -u):$(shell id -g) \
			/opt/airflow/data/raw /opt/airflow/data/clean /opt/airflow/data/logs; \
	else \
		echo "Docker Compose not found. Run: sudo chown -R $(shell id -u):$(shell id -g) raw clean logs" >&2; \
		exit 1; \
	fi

extract:
	$(PYTHON) -m agri_etl extract

normalize:
	$(PYTHON) -m agri_etl normalize

dq:
	$(PYTHON) -m agri_etl dq

load:
	$(PYTHON) -m agri_etl load

test:
	$(PYTHON) -m pytest

lint:
	$(PYTHON) -m ruff check agri_etl tests dags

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
