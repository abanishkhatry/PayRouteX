# PayRouteX backend

Setup and everyday commands are in the [root README](../README.md).

- `GET /health/live`: the process is up.
- `GET /health/ready`: 200 `ok`, 200 `degraded` (Redis or RabbitMQ down) or 503 (Postgres down).
- `GET /docs`: interactive API documentation.

To create a migration after changing a model, run this from `backend/` and review the result:

```sh
uv run alembic revision --autogenerate -m "describe the change"
```

New models must also be imported in `app/models/__init__.py`, or Alembic will not see them.

`make test-integration` recreates and uses its own database, `payroutex_test`, so your local data
is not touched.
