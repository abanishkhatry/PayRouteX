# PayRouteX backend

Requires [uv](https://docs.astral.sh/uv/). Run everything from `backend/`.

```sh
cp ../.env.example ../.env         # once
uv sync                            # install dependencies
uv run alembic upgrade head        # apply migrations (needs Postgres)
uv run uvicorn app.main:create_app --factory --reload --port 8001

uv run pytest                      # unit tests, no services needed
uv run pytest -m integration       # needs Postgres, Redis and RabbitMQ
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

- `GET /health/live`: the process is up.
- `GET /health/ready`: 200 `ok`, 200 `degraded` (Redis or RabbitMQ down) or 503 (Postgres down).
- `GET /docs`: interactive API documentation.
