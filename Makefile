.PHONY: setup up down logs test lint sample clean

setup:            ## create .env from the template (first time only)
	@test -f .env || cp .env.example .env
	@echo ".env ready"

up: setup         ## build images and start Airflow, Postgres and the dashboard
	docker compose up -d --build
	@echo "Airflow:   http://localhost:8080  (admin / admin)"
	@echo "Lake files: ./data/lake"
	@echo "Dashboard: http://localhost:8501"

down:             ## stop everything (data volumes are kept)
	docker compose down

clean:            ## stop everything AND delete all lake data and Airflow history
	docker compose down -v
	rm -rf logs data/lake

logs:
	docker compose logs -f airflow-scheduler

test:             ## run the test suite locally (needs Python 3.11 + Java 17)
	pytest -v

lint:
	ruff check .

sample:           ## generate offline synthetic data in data/sample
	python scripts/generate_sample_data.py --year 2024 --month 1 --months 3 --out data/sample
