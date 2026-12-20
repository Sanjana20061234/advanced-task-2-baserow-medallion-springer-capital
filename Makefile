.PHONY: env up down reset seed trigger verify demo demo-edit test-negative unit-test secret-scan

env:
	python scripts/generate_env.py

up:
	docker compose up -d --build

seed:
	docker compose run --rm baserow-seed

trigger:
	docker exec br-medallion-airflow-scheduler airflow dags unpause baserow_to_clickhouse
	docker exec br-medallion-airflow-scheduler airflow dags trigger baserow_to_clickhouse

verify:
	bash scripts/verify.sh

demo:
	bash scripts/demo.sh

demo-edit:
	python scripts/demo_edit_row.py

test-negative:
	python scripts/test_negative.py

unit-test:
	python -m unittest discover -s tests -v

down:
	docker compose down

reset:
	docker compose down -v
	rm -rf runtime/
