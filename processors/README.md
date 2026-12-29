# Payment processor simulator

One app that plays all three payment companies. It runs once per processor, and only the
settings in `config/` differ. All behaviour is simulated. It never imports backend code:
PayRouteX reaches it over HTTP only.

- `GET /health`: which processor is answering.
- `POST /authorize`: charge a pretend card. The same `request_key` always returns the first result.
- `GET /transactions/{request_key}`: what happened to an earlier charge, or 404 if nothing is
  recorded so far.

Every valid charge is approved for now.

`make up` runs all three in Docker. To run one directly, from `processors/`:

```sh
uv run uvicorn app.main:create_app --factory --env-file config/a.env --port 9001
```

Each processor records payments in its own SQLite ledger: a Docker volume under Compose, or
`processors/data/` when run directly. `make reset` deletes the Docker volumes.
