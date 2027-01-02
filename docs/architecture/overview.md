# PayRouteX architecture plan

## Services
- **API (FastAPI):** validates requests, creates payments, runs the fast path and serves status and admin endpoints. Routing is a module inside it, not a service.
- **Workers:** outbox publisher, payment worker (retry and recovery) and reconciliation worker. They share the API's codebase and domain functions, so there is one set of state rules.
- **Processors A, B, C:** one shared simulator codebase run as three containers with different config. Each has its own SQLite ledger on its own volume, so it stays independent of PayRouteX's Postgres.
- **Stores:** Postgres is authoritative. Redis holds health, metrics and breaker state. RabbitMQ only carries job IDs; workers always reload state from Postgres.

## Local setup
- `make up` runs everything in containers. Migrations are a separate job that must finish before the API starts, so the API never changes tables itself.
- Postgres runs locally in a container for now. Supabase was considered for access from other devices and postponed.

## Transaction and execution boundaries
- **Tx 1, create:** payment (`PENDING`), idempotency record and event.
- **Tx 2, claim:** move the payment to `PROCESSING` if its version matches; insert the routing decision and the attempt with its processor key and lease.
- **HTTP call:** runs only after Tx 2 commits, with a strict deadline and no DB connection held.
- **Tx 3, record:** update the attempt and payment if still unresolved, and add the event. If follow-up is needed, add the reconciliation job and outbox event here too.
- A crash after Tx 1 is safe to execute later. A crash after Tx 2 is treated as `UNKNOWN`, never as failed.

## Concurrency and idempotency
- Unique constraints on `(merchant_id, idempotency_key)` and on `payments.order_id` settle simultaneous duplicates.
- A partial unique index allows only one attempt per payment that is unresolved or succeeded. This blocks double charging even if the code has a bug.
- Every payment update checks status and version. Terminal states have no outgoing transitions, so late workers change nothing.
- Same key and same contents returns the existing payment; same key with different contents returns 409.

- The unique constraints are the protection; the lookup before them only makes retries cheap. A request that loses the race rolls back and returns the winner's payment.
- `tests/integration/test_payment_concurrency.py` proves this with 100 simultaneous requests.

## Processor calls
- The adapter turns every reply into approved, declined, not charged or unknown, so that decision is made in one place. It never retries.
- The attempt is saved as `DISPATCHING` before the call, and its ID is the key sent to the processor.
- **Failover:** after a refusal that may be retried, the refusal, the new routing decision and the next attempt are saved in one transaction, and then the next processor is called. Each processor is asked at most once per payment, and at most `MAX_PAYMENT_ATTEMPTS` (3) are asked. The payment stays `PROCESSING`.
- Nothing follows an unclear result. If our code tried anyway, the partial unique index would refuse the second attempt before anyone is called.
- `UNKNOWN` payments are settled by the workers; see "Messages". Interrupted ones (`PROCESSING`, `PENDING`) are found by the sweeper; see "Recovery of forgotten work".
- `tests/integration/test_payments_end_to_end.py` runs real processors under every fault and compares our database with their ledgers.

## Leases
- While a processor is being called, the attempt says which backend is calling (`lease_owner`) and until when (`lease_expires_at`, 30 seconds, by Postgres's clock). Saving a result clears both. A check constraint allows a lease only while `DISPATCHING`, and requires one then.
- An expired lease means "look into this", never "not charged". `app/services/leases.py` marks the attempt and payment `UNKNOWN`, so nobody else is asked. Row locks let only one worker do so.
- A late result is still saved if nobody has acted on the expired lease. After that it is ignored, and reconciliation must find the charge.
- The sweeper runs that code. A payment stuck at `PENDING` has no lease, because nobody was called.

## Messages
- The `publisher` container sends rows from `outbox_events` to RabbitMQ and marks them only after RabbitMQ confirms them. A crash in between sends a message twice, never zero times, so whoever receives it must cope with repeats.
- Publishers lock the rows they are sending and skip locked ones. Messages that failed before go last.
- `payment.reconciliation` is a durable quorum queue. A message handed out 5 times without being finished moves to `payment.reconciliation.dead`. That says nothing about the payment: its job is still in Postgres.
- The `reconciler` container receives them, up to 10 at once, and tells RabbitMQ "done" only after the result is saved. Repeats are harmless: the job in Postgres decides whether there is anything to do. When asked to stop, it finishes what it started.
- If handling fails, for example because Postgres is down, the message goes back after 1 second, then 2, 4 and so on. A message that cannot be understood goes straight to the dead queue.
- Only `app/messaging/rabbitmq.py` knows about RabbitMQ.

## Recovery of forgotten work
- The `sweeper` container searches Postgres every 10 seconds (`app/services/recovery.py`) for: attempts with an expired lease (marked `UNKNOWN`), `UNKNOWN` payments without a job (get one), jobs that are overdue or whose worker crashed (get a new message), and payments still `PENDING` after 30 seconds.
- A `PENDING` payment never reached a processor, so nobody was charged. Within `LATE_CHARGE_LIMIT_SECONDS` it is charged now. After that it becomes `FAILED` with `NEVER_STARTED`.
- No new message is sent while an old one still waits in the outbox, so a RabbitMQ outage does not pile them up.
- Several sweepers can run: each search locks a row and looks at it again before changing anything.

## Routing
- Two stages, in plain Python with no database access: rule processors out, then choose with a policy.
- Before any policy, routing also rules out a processor whose breaker is open (`CIRCUIT_OPEN`) or that has as many payments in progress as it can take (`AT_CAPACITY`). The second is a good guess: payments arriving together can slip past it, and then the processor refuses them and they fail over.
- If that leaves nobody, the payment is `FAILED` with `NO_ELIGIBLE_PROCESSOR` and nobody is called. Without Redis, neither check is made.
- The policy and weights are one row in `routing_settings`, read for every payment, so a change reaches every backend and applies to the next payment. Operators change it through `/api/v1/admin/routing-policy`.
- **Round robin** counts turns separately for each group of eligible processors. The counts are in each backend process's memory: losing them only makes the sharing uneven.
- **Lowest cost** compares the fixed fee plus percentage for this amount, and saves the fees in the decision's `scores`.
- **Lowest latency** compares the typical (p50) time of recent successful calls, leaving out processors that work less than 80% of the time unless all do.
- **Weighted** adds up success and approval rates, minus latency, cost and load. Each is first scaled from 0 to 1: latency against 1 second, cost against the dearest eligible processor, load against the processor's limit. The weights can be changed and are a starting point, not a proven best.
- While an eligible processor has fewer than 5 recent results, the last two send the payment to the one with the fewest. This is also how a processor gets another chance after a bad spell. Without Redis they take turns. The decision says when this happened.
- Approval rates are per processor, not per country or network: there is too little data to split them.
- `tests/integration/test_routing_end_to_end.py` works out each decision again from the saved row alone, with real processors under every policy.

## Processor metrics
- Redis keeps each processor's last 100 results, for at most 5 minutes, and the attempts in progress. Rates and percentiles are worked out when read.
- Declines count as the processor working. Response times come only from requests where it worked, because failing to connect is quick.
- Measuring happens after the result is saved in Postgres, and waits at most 0.2 seconds for Redis. If Redis is unavailable, payments carry on without it.

## Circuit breakers
- One per processor, in Redis, shared by every backend. It opens when at least 5 payments and at least half failed within 30 seconds. After 30 more seconds, 3 test payments are let through: all must work to close it, and one failure opens it again. The numbers are settings (`BREAKER_*`).
- Each decision is a Lua script, so checking for a free test place and taking it cannot be split by another request.
- A payment that chooses a half-open processor takes a test place before anything is saved. If none is left, it chooses again. If another request got to the payment first, the place is given back.
- If a backend crashes during a test payment, its place is freed after the lease time. Until then, that processor may not recover.
- Test payments are real ones, sent when the policy picks that processor, so recovery can take longer under policies that avoid it.
- Declines and permanent refusals count as working. `OVERLOADED` counts as neither, because a full processor is not a broken one.
- Results of attempts that started before it opened are ignored. Without Redis, every breaker counts as closed: breakers avoid trouble, they do not prevent double charges.

## Proof for Milestone 5
- `tests/integration/test_reliability_end_to_end.py` runs a "very bad day" under each policy: 200 customers pay within 5 seconds, some of them twice or with a second key, while the real processor programs refuse, hang, lose answers and are killed, and some requests are stopped partway, like a crash.
- Afterwards every payment is compared with the processors' ledgers and with its own history (`check_against_ledgers`): never more than one charge, `SUCCEEDED` means charged, `FAILED` means not charged, and nothing follows an unclear attempt. All end-to-end tests use the same check.
- The problems come from a fixed seed, but the exact timing varies between runs.

## Proof for Milestone 6
- `tests/integration/test_recovery_end_to_end.py` repeats the bad day under each policy with two real publishers, reconcilers and sweepers. They are killed at random, reconcilers preferably in the middle of a check, and the connection to RabbitMQ is cut.
- Then the faults stop and nobody helps. Every payment must become `SUCCEEDED` or `FAILED` and agree with the ledgers, with no job open and both queues empty.
- A second test covers a processor that never comes back: its payments end with a person, still `UNKNOWN`.
- Waiting times are shortened to seconds. The workers run as separate processes, as in production, but a "backend crash" is a request stopped partway inside the test.

## Data model decisions
- Products and card profiles use short readable IDs. Everything customers create uses UUIDs.
- `payment_events` uses a counting number, because events saved together share a timestamp. A trigger refuses updates and deletes. The app still logs in as a database administrator, so this prevents mistakes, not misuse.
- `routing_decisions` copies the eligible processors and the reasons for excluding the others, so later settings changes do not rewrite the past. It is append-only in the same way, and is saved in the same transaction as the attempt.
- An order copies its total, so later price changes do not alter it.
- `processors` has no `base_url`. The address depends on where the backend runs (in a container or directly on the Mac), and both share one database, so addresses are settings.

## Failure and reconciliation
- **Confirmed no charge:** may retry or fail over, up to a set attempt limit. **Decline or permanent error:** `FAILED`. **Anything else**, including a timeout or bare 5xx: `UNKNOWN`.
- Only refusals with a reason we know to be temporary may go to another processor (`app/domain/failures.py`). A confirmed refusal with a reason we do not recognise ends the payment: nobody was charged, but we cannot say that trying again would be right.
- A payment that becomes `UNKNOWN` gets a row in `reconciliation_jobs` and a message in `outbox_events`, in the same transaction. `payment_status.py` is the only place that changes a status, so neither an unclear answer nor an expired lease can skip this. Each attempt can have only one job.
- The job says whether the payment has been settled. The message only says that workers must be told, and contains nothing but the job's ID.
- "No charge" counts only if the processor has recorded it as final for that key, or if we never opened a connection and so sent nothing. Otherwise a delayed original request could still charge after we fail over.
- `app/services/reconciliation.py` works on one job: claim it (job `RUNNING` with a lease, payment `RECONCILING`), look up the original key at the original processor with no transaction open, then save the answer. The payment's version guards that last step, so a worker that lost its job changes nothing.
- If the processor has no record, the charge is sent again to the same processor with the same key, but only within `LATE_CHARGE_LIMIT_SECONDS` (10 minutes) of the original attempt. The same limit applies to trying another processor after a confirmed "not charged". After that, we only look.
- If the resend cannot connect, that proves nothing about the original request, so the payment stays unclear.
- Without an answer, the next check waits 30 seconds, then twice as long each time, up to 15 minutes, varying by 10%. The message for it is saved with the job and has a `send_after` time, so all waiting happens in Postgres.
- After 9 checks (about an hour) the job becomes `MANUAL_REVIEW` and the payment gets `requires_manual_review`, but stays `UNKNOWN`, because we still do not know. An operator can ask for more checks (`/api/v1/admin/reconciliation`), but nobody can declare a payment paid or failed by hand. Open breakers block new payments, not reconciliation.
- **Redis down:** round robin over eligible processors, with a small in-process concurrency cap. **Postgres down:** no new charges.

## Changes to the spec (please confirm)
- Add transitions `PENDING → FAILED` (no eligible processor) and `RECONCILING → PROCESSING` (retry after a confirmed no charge).
- Add lease owner and expiry to attempts and reconciliation jobs.
- A second key for an already-paid-for or in-progress order returns 409 with the existing payment ID. Paying again after a decline needs a new order.

## Build order
1. **Foundation:** monorepo, FastAPI and React skeletons, Compose with Postgres, Redis and RabbitMQ, Alembic, health checks, tests, README. **Stop for your review.**
2. **Payment core:** orders, payments, state machine and idempotency. Proof: 100 simultaneous duplicates create one payment.
3. **Processors:** simulators, ledgers, faults and execution. Ambiguous payments stay `UNKNOWN` until step 6.
4. **Routing:** eligibility, four policies and recorded explanations.
5. **Reliability:** leases, circuit breakers, retry classification and failover.
6. **Recovery:** outbox, workers and reconciliation. Proof: a lost response or killed worker ends with exactly one ledger charge.
7. **Storefront, dashboard, observability, then benchmarks** (Milestones 7–10), with each invariant mapped to its test in `docs/`.
