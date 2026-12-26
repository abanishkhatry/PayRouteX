.DEFAULT_GOAL := help
.PHONY: help up down logs migrate dev web test test-integration lint reset

help: ## Show these commands
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

.env:
	cp .env.example .env

up: .env ## Start the data services and processors, and wait until they are healthy
	docker compose up -d --build --wait

down: ## Stop the services and keep their data
	docker compose down

logs: ## Follow the service logs
	docker compose logs -f

migrate: .env ## Apply database migrations
	cd backend && uv run alembic upgrade head

dev: .env ## Run the backend on port 8010 with auto-reload
	cd backend && uv run uvicorn app.main:create_app --factory --reload --port 8010

frontend/node_modules: frontend/package-lock.json
	cd frontend && npm ci
	@touch $@

web: frontend/node_modules ## Run the frontend on port 5174 (needs `make dev` in another terminal)
	cd frontend && npm run dev

test: frontend/node_modules ## Run unit tests (no services needed)
	cd backend && uv run pytest
	cd processors && uv run pytest
	cd frontend && npm test

test-integration: .env ## Run integration tests (needs `make up`)
	cd backend && uv run pytest -m integration

lint: frontend/node_modules ## Check lint, formatting and types
	cd backend && uv run ruff check . && uv run ruff format --check . && uv run mypy
	cd processors && uv run ruff check . && uv run ruff format --check . && uv run mypy
	cd frontend && npm run lint

reset: ## Stop the services and DELETE all local data
	docker compose down --volumes
