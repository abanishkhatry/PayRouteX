# PayRouteX

A distributed payment orchestration engine that routes simulated payments across several
processors, demonstrated through a fictional coffee shop. No real money or card data is involved.

**Status:** each payment is routed to one of three simulated processors by a policy operators can
change, and every choice is explained. If a processor surely did not charge, another
one is tried, and processors that keep failing are left alone until they recover. If nobody knows
whether a payment was charged, it becomes `UNKNOWN`, and background workers ask the processor until
it is settled or a person must look. The storefront is next. See the
[architecture plan](docs/architecture/overview.md).

## Getting started

You need Docker. To work on the code you also need [uv](https://docs.astral.sh/uv/) and
Node.js 22.12 or newer.

```sh
make up        # build and start everything, including database migrations
```

Then open <http://localhost:5174/admin>. The health panel should show all three services as up.

While changing code, replace a container with a version that reloads as you save. Each command
stops the matching container first, and `make up` brings it back.

```sh
make dev       # backend
make web       # in a second terminal: frontend
```

When `make dev` is running, use `make web` too: the frontend container only talks to the backend
container. After adding a migration, run `make migrate`.

To try a payment, open <http://localhost:8010/docs>, create an order, then create a payment for it
with any `Idempotency-Key`. Sending the same request again returns the same payment.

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

If a data service or processor port is already in use, change it in `.env` and run `make up`
again. The frontend and backend ports, 5174 and 8010, are fixed.
