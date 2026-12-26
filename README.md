# PayRouteX

A distributed payment orchestration engine that routes simulated payments across several
processors, demonstrated through a fictional coffee shop. No real money or card data is involved.

**Status:** foundation in progress. See the [architecture plan](docs/architecture/overview.md).

## Getting started

You need Docker, [uv](https://docs.astral.sh/uv/) and Node.js 22.12 or newer.

```sh
make up        # start Postgres, Redis, RabbitMQ and the three processors
make migrate   # apply database migrations
make dev       # run the backend on http://localhost:8010
make web       # in a second terminal: run the frontend on http://localhost:5174
```

Then open <http://localhost:5174/admin>. The health panel should show all three services as up.

Run `make` to list every command. `make down` keeps your data; `make reset` deletes it.

| Service | Address | Login |
|---|---|---|
| Storefront | <http://localhost:5174> | none |
| Admin dashboard | <http://localhost:5174/admin> | none yet |
| Backend API docs | <http://localhost:8010/docs> | none |
| RabbitMQ dashboard | <http://localhost:15672> | `payroutex` / `payroutex` |
| Postgres | `127.0.0.1:5433`, database `payroutex` | `payroutex` / `payroutex` |
| Redis | `127.0.0.1:6379` | none |
| Processors A, B, C | <http://localhost:9001/health>, `9002`, `9003` | none |

If a port is already in use, change it in `.env` and run `make up` again.
