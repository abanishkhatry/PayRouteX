"""Tries to break each rule directly in Postgres, without going through our own code."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.domain.attempt_state import AttemptStatus, is_attempt_final
from app.models import PaymentAttempt, PaymentEvent, Processor
from tests.integration.helpers import new_payment

pytestmark = pytest.mark.integration


def new_attempt(
    session: Session, payment_id: UUID, number: int, status: AttemptStatus, **changes: Any
) -> PaymentAttempt:
    calling = status is AttemptStatus.DISPATCHING
    values = {
        "processor_id": "a",
        "processor_request_key": str(uuid4()),
        "lease_owner": "backend-1" if calling else None,
        "lease_expires_at": datetime.now(UTC) if calling else None,
        "completed_at": datetime.now(UTC) if is_attempt_final(status) else None,
        **changes,
    }
    attempt = PaymentAttempt(payment_id=payment_id, attempt_number=number, status=status, **values)
    session.add(attempt)
    session.flush()
    return attempt


def test_three_processors(session: Session) -> None:
    processors = session.scalars(select(Processor).order_by(Processor.id)).all()
    assert [
        (p.id, p.name, len(p.supported_countries), p.base_fee_minor, p.percentage_fee)
        for p in processors
    ] == [
        ("a", "Processor A", 3, 30, Decimal("2.90")),
        ("b", "Processor B", 5, 10, Decimal("1.90")),
        ("c", "Processor C", 6, 20, Decimal("2.40")),
    ]
    assert all(p.enabled and p.supported_currencies == ["USD"] for p in processors)
    assert [p.id for p in processors if "NP" in p.supported_countries] == ["c"]


@pytest.mark.parametrize("first", list(AttemptStatus))
@pytest.mark.parametrize("second", ["a", "b"])
def test_only_one_attempt_may_charge(session: Session, first: AttemptStatus, second: str) -> None:
    """The rule that prevents double charging, whichever processor is tried second."""
    payment = new_payment(session)
    new_attempt(session, payment.id, 1, first)
    if first in (AttemptStatus.DECLINED, AttemptStatus.FAILED_NO_CHARGE):
        new_attempt(session, payment.id, 2, AttemptStatus.CREATED, processor_id=second)
    else:
        with pytest.raises(IntegrityError, match="uq_payment_attempts_one_that_may_charge"):
            new_attempt(session, payment.id, 2, AttemptStatus.CREATED, processor_id=second)


def test_attempt_numbers_and_keys_are_unique(session: Session) -> None:
    payment = new_payment(session)
    refused = AttemptStatus.FAILED_NO_CHARGE
    new_attempt(session, payment.id, 1, refused, processor_request_key="key-1")
    # Another processor keeps its own keys, so the same one is fine there.
    new_attempt(session, payment.id, 2, refused, processor_id="b", processor_request_key="key-1")
    with (
        pytest.raises(IntegrityError, match="uq_payment_attempts_payment_id_attempt_number"),
        session.begin_nested(),
    ):
        new_attempt(session, payment.id, 2, refused)
    with pytest.raises(
        IntegrityError, match="uq_payment_attempts_processor_id_processor_request_key"
    ):
        new_attempt(session, payment.id, 3, refused, processor_request_key="key-1")


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"processor_id": "z"}, "fk_payment_attempts_processor_id_processors"),
        ({"attempt_number": 0}, "ck_payment_attempts_attempt_number_positive"),
        ({"latency_ms": -1}, "ck_payment_attempts_latency_not_negative"),
        ({"status": "MAYBE"}, "ck_payment_attempts_status_known"),
        ({"status": "DISPATCHING"}, "ck_payment_attempts_lease_only_while_dispatching"),
        (
            {"status": "DISPATCHING", "lease_owner": "backend-1"},
            "ck_payment_attempts_lease_only_while_dispatching",
        ),
        (
            {"lease_owner": "backend-1", "lease_expires_at": datetime.now(UTC)},
            "ck_payment_attempts_lease_only_while_dispatching",
        ),
        ({"status": "SUCCEEDED"}, "ck_payment_attempts_completed_at_matches_status"),
        (
            {"completed_at": datetime.now(UTC)},
            "ck_payment_attempts_completed_at_matches_status",
        ),
    ],
)
def test_bad_attempts_are_refused(
    session: Session, changes: dict[str, Any], constraint: str
) -> None:
    values = {
        "payment_id": new_payment(session).id,
        "attempt_number": 1,
        "processor_id": "a",
        "processor_request_key": "key-1",
        **changes,
    }
    session.add(PaymentAttempt(**values))
    with pytest.raises(IntegrityError, match=constraint):
        session.flush()


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"supported_countries": []}, "supported_countries_codes"),
        ({"supported_countries": ["US", "np"]}, "supported_countries_codes"),
        ({"supported_countries": ["US", None]}, "supported_countries_codes"),
        ({"supported_currencies": ["us"]}, "supported_currencies_codes"),
        ({"supported_networks": ["VISA", "AMEX"]}, "supported_networks_known"),
        ({"base_fee_minor": -1}, "base_fee_not_negative"),
        ({"percentage_fee": Decimal(101)}, "percentage_fee_in_range"),
        ({"max_concurrency": 0}, "max_concurrency_positive"),
    ],
)
def test_bad_processors_are_refused(
    session: Session, changes: dict[str, Any], constraint: str
) -> None:
    values = {
        "id": "d",
        "name": "Processor D",
        "supported_countries": ["US"],
        "supported_networks": ["VISA"],
        "supported_currencies": ["USD"],
        "base_fee_minor": 10,
        "percentage_fee": Decimal("2.5"),
        "max_concurrency": 5,
        **changes,
    }
    session.add(Processor(**values))
    with pytest.raises(IntegrityError, match=f"ck_processors_{constraint}"):
        session.flush()


def test_payment_and_events_point_to_processor_and_attempt(session: Session) -> None:
    payment = new_payment(session, selected_processor_id="a")
    attempt = new_attempt(session, payment.id, 1, AttemptStatus.DISPATCHING)
    session.add(
        PaymentEvent(
            payment_id=payment.id,
            attempt_id=attempt.id,
            event_type="STATUS_CHANGED",
            previous_state="PENDING",
            new_state="PROCESSING",
        )
    )
    session.flush()
    with pytest.raises(IntegrityError, match="fk_payments_selected_processor_id_processors"):
        new_payment(session, selected_processor_id="z")
