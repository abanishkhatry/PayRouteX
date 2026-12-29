# Payment processor simulator

One app that plays all three payment companies. It runs once per processor, and only the
settings in `config/` differ. All behaviour is simulated. It never imports backend code:
PayRouteX reaches it over HTTP only.

- `GET /health`: which processor is answering.
- `POST /authorize`: charge a pretend card. The same `request_key` always returns the first result.
- `GET /transactions/{request_key}`: what happened to an earlier charge, or 404 if nothing is
  recorded so far.

Each processor has its own speed, approval rates and limit on charges at once, set in `config/`.

- Approvals are calculated from the request key, not picked at random, so results can be repeated.
- A processor slows down as it fills up. When full it answers 503 and records the charge as
  `REJECTED`, which is final: that key can never be charged later.

`make up` runs all three in Docker. To run one directly, from `processors/`:

```sh
uv run uvicorn app.main:create_app --factory --env-file config/a.env --port 9001
```

Each processor records payments in its own SQLite ledger: a Docker volume under Compose, or
`processors/data/` when run directly. `make reset` deletes the Docker volumes.

## Failing on purpose

These need the header `X-Admin-Token`. Its value comes from `PROCESSOR_ADMIN_TOKEN` in the root
`.env`, or is `local-only-admin-token` if that is not set.

- `POST /admin/faults`: turn a fault on, for example
  `{"mode": "LOST_RESPONSE", "percentage": 50, "duration_seconds": 30}`. Only `mode` is required.
- `DELETE /admin/faults`: go back to normal.
- `PUT /admin/config`: change speed, limit or approval rates.

| Mode | The caller sees | Ledger |
|---|---|---|
| `UNAVAILABLE` | 503 on every request, including lookups | nothing |
| `TRANSIENT_REJECTION` | 503 | `REJECTED` |
| `PERMANENT_REJECTION` | 400 | `REJECTED` |
| `DECLINE` | 200, `DECLINED` | `DECLINED` |
| `OVERLOAD` | 503 | `REJECTED` |
| `SERVER_ERROR` | a bare 500 | nothing |
| `TIMEOUT` | no answer | nothing |
| `LOST_RESPONSE` | a dropped connection | the real result |
| `DELAYED_RESPONSE` | the answer, very late | the real result |
| `EXTRA_LATENCY` | the answer, later than usual | the real result |

One fault can be on at a time, and a restart clears it along with any config changes.
