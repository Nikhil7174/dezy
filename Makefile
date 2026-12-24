.PHONY: infra migrate api worker dev test web

infra:
	docker compose up -d

migrate:
	uv run mapping-migrate

api:
	uv run mapping-api

worker:
	uv run mapping-worker

dev:
	uv run mapping-dev

test:
	uv run pytest

web:
	cd web && npm run dev
