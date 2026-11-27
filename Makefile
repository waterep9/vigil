.PHONY: install dev test run load verify docker clean

install:
	python -m venv .venv
	.venv/bin/pip install -r requirements-dev.txt

test:
	.venv/bin/python -m pytest

run:
	.venv/bin/python -m vigil

load:
	.venv/bin/python scripts/loadtest.py --base http://127.0.0.1:8080 --token dev-admin-token

verify:
	.venv/bin/python scripts/scenarios.py --base http://127.0.0.1:8080 --token dev-admin-token

docker:
	docker compose up --build -d

clean:
	rm -rf .venv .pytest_cache data
