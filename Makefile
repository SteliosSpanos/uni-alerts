.PHONY: install db db-reset migrate test lint fmt scrape image run-image k8s-images

install:
	uv sync --all-packages

db:
	docker compose up -d --wait db redis

db-reset:
	docker compose down -v

migrate:
	uv run alembic upgrade head

test:
	uv run pytest

lint:
	uv run ruff check .
	uv run ruff format --check .

fmt:
	uv run ruff check --fix .
	uv run ruff format .

scrape:
	uv run python -m scraper --once

image:
	docker build -f services/scraper/Dockerfile -t scraper:dev .

run-image:
	docker run --rm --env-file .env --network host scraper:dev

K3D_CLUSTER ?= demo

k8s-images: image
	docker build -f migrations/Dockerfile -t uni-alerts-migrate:dev .
	k3d image import scraper:dev uni-alerts-migrate:dev -c $(K3D_CLUSTER)
