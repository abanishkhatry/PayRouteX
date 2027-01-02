"""The rule that completes Milestone 6: unclear payments are settled without anyone's help, and
without charging twice.

The very bad day again, now with the real background programs. They are killed too, and the
connection to RabbitMQ is cut. Afterwards every payment must be settled, and agree with the
processors' ledgers.
"""

import asyncio
import os
import signal
import subprocess
import sys
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from random import Random
from uuid import UUID

import pytest
from aio_pika.abc import AbstractChannel
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import Engine, func, or_, select, update
from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.domain.routing import RoutingPolicy
from app.main import create_app
from app.models import OutboxEvent, Payment, PaymentEvent, ReconciliationJob
from tests.integration.bad_day import CARDS, CUSTOMERS, customer, keep_breaking
from tests.integration.end_to_end import check_against_ledgers, new_request, pay
from tests.integration.helpers import ADMIN, set_routing_policy
from tests.integration.rabbitmq import Relay, rabbitmq_relay
from tests.integration.real_processor import RealProcessor, running

pytestmark = pytest.mark.integration

BACKEND = Path(__file__).parents[2]
# Two of each, so that they also get in each other's way.
PROGRAMS = ["publisher", "reconciler", "sweeper"] * 2
# Real life, but much faster.
FAST = {
    "PROCESSOR_TOTAL_TIMEOUT_SECONDS": "0.5",
    "ATTEMPT_LEASE_SECONDS": "1.5",
    "RECONCILIATION_FIRST_WAIT_SECONDS": "0.5",
    "RECONCILIATION_LONGEST_WAIT_SECONDS": "1",
    # Nobody gives up during the day. The last test is about giving up.
    "RECONCILIATION_MAX_CHECKS": "100",
    "OUTBOX_POLL_SECONDS": "0.1",
    "SWEEP_SECONDS": "0.3",
    "RECOVERY_GRACE_SECONDS": "1.5",
    "BREAKER_WINDOW_SECONDS": "2",
    "BREAKER_OPEN_SECONDS": "0.4",
}
# How long the background programs get to settle everything once the day is over.
EVENING_SECONDS = 30


class Program:
    """One real background program, in a process of its own."""

    def __init__(self, name: str, queue: str, environment: dict[str, str]) -> None:
        self.name = name
        self._command = [sys.executable, "-m", "tests.integration.run_worker"]
        self._command += [f"app.workers.{name}", queue]
        self._environment = environment
        self._process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        self._process = subprocess.Popen(
            self._command, cwd=BACKEND, env=self._environment, stderr=subprocess.DEVNULL
        )

    def stop(self, how: signal.Signals = signal.SIGTERM) -> int:
        assert self._process is not None
        self._process.send_signal(how)
        return self._process.wait(timeout=10)


@dataclass
class Town:
    """Everything that runs in one test."""

    client: AsyncClient
    relay: Relay
    channel: AbstractChannel
    queue: str
    programs: list[Program] = field(default_factory=list)

    async def messages(self) -> int:
        """Waiting for a worker, or in the dead queue."""
        total = 0
        for name in (self.queue, f"{self.queue}.dead"):
            declared = await self.channel.declare_queue(name, passive=True)
            total += declared.declaration_result.message_count or 0
        return total


@asynccontextmanager
async def empty_redis() -> AsyncIterator[str]:
    """One of Redis's numbered databases that nobody uses. Our programs share it."""
    base = str(get_settings().redis_url).rsplit("/", 1)[0]
    for number in range(15, 0, -1):
        redis = Redis.from_url(f"{base}/{number}")
        # Taking it is one step, so two test runs cannot choose the same one.
        if await redis.dbsize() == 0 and await redis.set("in-use", 1, nx=True, ex=600):
            break
        await redis.aclose()
    else:
        raise AssertionError("every Redis database is in use")
    try:
        yield f"{base}/{number}"
    finally:
        await redis.flushdb()
        await redis.aclose()


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, RealProcessor]]:
    folder = tmp_path_factory.mktemp("processors")
    processors = {id: RealProcessor(id, folder, latency_ms=40) for id in "abc"}
    with running(*processors.values()):
        yield processors


@asynccontextmanager
async def town(
    real: dict[str, RealProcessor],
    engine: Engine,
    channel: AbstractChannel,
    queue: str,
    **changes: str,
) -> AsyncIterator[Town]:
    with Session(engine) as session:
        # Jobs of other tests, whose processors are gone.
        session.execute(
            update(ReconciliationJob)
            .where(ReconciliationJob.status.in_(["PENDING", "RUNNING"]))
            .values(status="MANUAL_REVIEW", lease_owner=None, lease_expires_at=None)
        )
        session.commit()
    async with empty_redis() as redis_url, rabbitmq_relay() as relay:
        # The API and the programs get the same settings.
        values = FAST | changes | {f"PROCESSOR_{id.upper()}_URL": real[id].url for id in real}
        values |= {"REDIS_URL": redis_url, "RABBITMQ_URL": relay.url}
        app = create_app(Settings(**{name.lower(): value for name, value in values.items()}))  # type: ignore[arg-type]
        # Many programs share one Postgres here, so each gets only a few connections.
        environment = {**os.environ, **values}
        environment |= {"DATABASE_POOL_SIZE": "5", "DATABASE_MAX_OVERFLOW": "2"}
        programs = [Program(name, queue, environment) for name in PROGRAMS]
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app), base_url="http://test") as client,
        ):
            try:
                for program in programs:
                    program.start()
                yield Town(client, relay, channel, queue, programs)
            finally:
                # Stopping politely must always work.
                codes = [await asyncio.to_thread(program.stop) for program in programs]
                for processor in real.values():
                    await processor.set_fault(None)
        assert set(codes) == {0}


async def keep_killing(
    program: Program, engine: Engine, random: Random, day_over: asyncio.Event
) -> int:
    """Returns how often. Workers are killed while a check is running, whenever there is one."""
    killed = 0
    while not day_over.is_set():
        if program.name != "reconciler":
            await asyncio.sleep(random.uniform(1, 2))
        else:
            await asyncio.sleep(random.uniform(0.7, 1.2))
            for _ in range(100):
                if count(engine, ReconciliationJob.status == "RUNNING"):
                    break
                await asyncio.sleep(0.01)
        await asyncio.to_thread(program.stop, signal.SIGKILL)
        killed += 1
        await asyncio.sleep(random.uniform(0, 0.3))
        program.start()
    return killed


async def keep_cutting(relay: Relay, random: Random, day_over: asyncio.Event) -> None:
    while not day_over.is_set():
        await asyncio.sleep(random.uniform(1.5, 2.5))
        relay.cut()


def count(engine: Engine, *conditions: object) -> int:
    with Session(engine) as session:
        query = select(func.count()).select_from(ReconciliationJob)
        return session.scalars(query.where(*conditions)).one()  # type: ignore[arg-type]


def payments_of(engine: Engine, requests: Sequence[dict[str, dict[str, str]]]) -> list[Payment]:
    ids = [UUID(request["json"]["order_id"]) for request in requests]
    with Session(engine, expire_on_commit=False) as session:
        return list(session.scalars(select(Payment).where(Payment.order_id.in_(ids))))


async def wait_until(done: Callable[[], bool], what: Callable[[], object]) -> float:
    """Returns how many seconds it took."""
    clock = asyncio.get_running_loop().time
    start = clock()
    while not done():
        assert clock() - start < EVENING_SECONDS, f"not finished in time: {what()}"
        await asyncio.sleep(0.1)
    return clock() - start


@pytest.mark.parametrize("routing_policy", RoutingPolicy)
async def test_a_very_bad_day_ends_well(
    real: dict[str, RealProcessor],
    database_engine: Engine,
    channel: AbstractChannel,
    queue_name: str,
    routing_policy: RoutingPolicy,
) -> None:
    set_routing_policy(database_engine, routing_policy)
    seed = f"bad day with workers {routing_policy}"
    random = Random(seed)
    async with town(real, database_engine, channel, queue_name) as here:
        requests = [await new_request(here.client, random.choice(CARDS)) for _ in range(CUSTOMERS)]
        day_over = asyncio.Event()
        async with asyncio.TaskGroup() as day:
            for id, processor in real.items():
                day.create_task(keep_breaking(processor, Random(f"{seed} {id}"), day_over))
            killers = [
                day.create_task(
                    keep_killing(program, database_engine, Random(f"{seed} {number}"), day_over)
                )
                for number, program in enumerate(here.programs)
            ]
            day.create_task(keep_cutting(here.relay, random, day_over))
            async with asyncio.TaskGroup() as customers:
                answers = [
                    customers.create_task(
                        customer(here.client, request, Random(f"{seed} {number}"))
                    )
                    for number, request in enumerate(requests)
                ]
            day_over.set()

        # The evening: nothing breaks any more, and nobody helps.
        def statuses() -> Counter[str]:
            return Counter(payment.status for payment in payments_of(database_engine, requests))

        seconds = await wait_until(lambda: set(statuses()) <= {"SUCCEEDED", "FAILED"}, statuses)

        payments = payments_of(database_engine, requests)
        ids = [payment.id for payment in payments]
        # Some requests were lost before anything was saved, so nothing was charged either. But
        # whoever got an answer must have a payment.
        saved_orders = {str(payment.order_id) for payment in payments}
        for request, answer in zip(requests, answers, strict=True):
            assert not answer.result() or request["json"]["order_id"] in saved_orders
        check_against_ledgers(database_engine, real.values(), [str(id) for id in ids])
        assert not any(payment.requires_manual_review for payment in payments)

        # Nothing is left over: no open jobs, no unsent messages, and both queues are empty.
        mine = ReconciliationJob.payment_id.in_(ids)
        assert count(database_engine, mine, ReconciliationJob.status != "RESOLVED") == 0
        await wait_until(lambda: unsent(database_engine, ids) == 0, lambda: "unsent messages")
        async with asyncio.timeout(10):
            while await here.messages():  # noqa: ASYNC110
                await asyncio.sleep(0.1)

        # It really was a bad day. Otherwise, passing would prove little.
        saved = what_happened(database_engine, ids)
        killed = sum(killer.result() for killer in killers)
        print(
            routing_policy,
            dict(statuses()),
            dict(saved),
            f"{killed=} {seconds=:.1f} never saved={CUSTOMERS - len(ids)}",
        )
        assert min(saved["was unclear"], saved["backend crashed"], saved["worker crashed"]) > 0
        assert saved["settled as SUCCEEDED"] > 0
        assert killed >= len(PROGRAMS)


def unsent(engine: Engine, payment_ids: list[UUID]) -> int:
    with Session(engine) as session:
        return session.scalars(
            select(func.count())
            .select_from(OutboxEvent)
            .where(OutboxEvent.aggregate_id.in_(payment_ids), OutboxEvent.published_at.is_(None))
        ).one()


def what_happened(engine: Engine, payment_ids: list[UUID]) -> Counter[str]:
    counts: Counter[str] = Counter()
    with Session(engine) as session:
        for event in session.scalars(
            select(PaymentEvent).where(
                PaymentEvent.payment_id.in_(payment_ids),
                or_(PaymentEvent.new_state == "UNKNOWN", PaymentEvent.previous_state.is_not(None)),
            )
        ):
            change = (event.previous_state, event.new_state)
            crashed = event.details.get("reason") == "LEASE_EXPIRED"
            counts["was unclear"] += change == ("PROCESSING", "UNKNOWN")
            counts["backend crashed"] += change == ("PROCESSING", "UNKNOWN") and crashed
            counts["worker crashed"] += change == ("RECONCILING", "UNKNOWN") and crashed
            if event.previous_state == "RECONCILING" and event.new_state != "UNKNOWN":
                counts[f"settled as {event.new_state}"] += 1
    return counts


async def test_processor_never_comes_back(
    real: dict[str, RealProcessor],
    database_engine: Engine,
    channel: AbstractChannel,
    queue_name: str,
) -> None:
    """It charged, its answers got lost, and then it is gone. We must not guess."""
    set_routing_policy(database_engine, RoutingPolicy.ROUND_ROBIN)
    processor = real["c"]
    async with town(
        real, database_engine, channel, queue_name, RECONCILIATION_MAX_CHECKS="3"
    ) as here:
        # Only C takes this card. The processor is gone before any check can reach it.
        for program in here.programs:
            await asyncio.to_thread(program.stop, signal.SIGKILL)
        await processor.set_fault({"mode": "LOST_RESPONSE"})
        requests = [await new_request(here.client, "NP-01") for _ in range(4)]
        for request in requests:
            assert (await pay(here.client, request)).json()["status"] == "UNKNOWN"
        processor.stop()
        try:
            for program in here.programs:
                program.start()

            def payments() -> list[Payment]:
                return payments_of(database_engine, requests)

            await wait_until(
                lambda: all(payment.requires_manual_review for payment in payments()),
                lambda: [payment.status for payment in payments()],
            )
            assert {payment.status for payment in payments()} == {"UNKNOWN"}
            ids = [payment.id for payment in payments()]
            mine = ReconciliationJob.payment_id.in_(ids)
            assert count(database_engine, mine, ReconciliationJob.status == "MANUAL_REVIEW") == 4
            check_against_ledgers(database_engine, real.values(), [str(id) for id in ids])
        finally:
            processor.start()
            await asyncio.to_thread(processor.wait_until_ready)

        # Much later it is back after all, and a person asks for another check.
        url = "/api/v1/admin/reconciliation"
        jobs = (await here.client.get(f"{url}?status=MANUAL_REVIEW", headers=ADMIN)).json()
        for job in jobs:
            if UUID(job["payment_id"]) in ids:
                retry = await here.client.post(f"{url}/{job['id']}/retry", headers=ADMIN)
                assert retry.status_code == 202
        await wait_until(
            lambda: {payment.status for payment in payments()} == {"SUCCEEDED"},
            lambda: [payment.status for payment in payments()],
        )
        check_against_ledgers(database_engine, real.values(), [str(id) for id in ids])
