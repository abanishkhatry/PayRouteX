# PayRouteX

A distributed payment orchestration engine that routes simulated payments across several
processors, demonstrated through a fictional coffee shop. No real money or card data is involved.

**Status:** foundation in progress. See the [architecture plan](docs/architecture/overview.md).

## Getting started

You need Docker and [uv](https://docs.astral.sh/uv/).

```sh
make up        # start Postgres, Redis, RabbitMQ and the three processors
make migrate   # apply database migrations
make dev       # run the backend on http://localhost:8001
```

Then open <http://localhost:8001/health/ready>. All three dependencies should be `up`.

Run `make` to list every command. `make down` keeps your data; `make reset` deletes it.

| Service | Address | Login |
|---|---|---|
| Backend API docs | <http://localhost:8001/docs> | none |
| RabbitMQ dashboard | <http://localhost:15672> | `payroutex` / `payroutex` |
| Postgres | `127.0.0.1:5433`, database `payroutex` | `payroutex` / `payroutex` |
| Redis | `127.0.0.1:6379` | none |
| Processors A, B, C | <http://localhost:9001/health>, `9002`, `9003` | none |

If a port is already in use, change it in `.env` and run `make up` again.
