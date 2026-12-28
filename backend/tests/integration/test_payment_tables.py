"""Tries to break each rule directly in Postgres, without going through our own code."""

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.domain.payment_state import PaymentStatus, is_final
from app.models import IdempotencyRecord, Order, Payment, PaymentEvent

pytestmark = pytest.mark.integration


@pytest.fixture
def session(database_engine: Engine) -> Iterator[Session]:
    """Nothing is committed, so every test leaves the database as it found it."""
    with Session(database_engine) as session:
        yield session


def new_order(session: Session) -> Order:
    order = Order(product_id="latte", quantity=1, amount_minor=500, currency="USD")
    session.add(order)
    session.flush()
    return order


def new_payment(session: Session, **changes: Any) -> Payment:
    values: dict[str, Any] = {
        "card_profile_id": "NP-01",
        "amount_minor": 500,
        "currency": "USD",
        **changes,
    }
    if "order_id" not in values:
        values["order_id"] = new_order(session).id
    payment = Payment(**values)
    session.add(payment)
    session.flush()
    return payment


def new_record(session: Session, **changes: Any) -> None:
    values = {"merchant_id": "global-coffee", "idempotency_key": "key-1", **changes}
    session.add(
        IdempotencyRecord(
            request_fingerprint="f" * 64, payment_id=new_payment(session).id, **values
        )
    )
    session.flush()


def test_new_payment_defaults(session: Session) -> None:
    payment = new_payment(session)
    assert (payment.status, payment.version) == ("PENDING", 1)
    assert payment.requires_manual_review is False
    assert payment.failure_code is None
    assert payment.completed_at is None


def test_one_payment_per_order(session: Session) -> None:
    order = new_order(session)
    new_payment(session, order_id=order.id)
    with pytest.raises(IntegrityError, match="uq_payments_order_id"):
        new_payment(session, order_id=order.id)


def test_each_key_is_used_once_per_merchant(session: Session) -> None:
    new_record(session)
    new_record(session, idempotency_key="key-2")
    new_record(session, merchant_id="another-shop")
    with pytest.raises(IntegrityError, match="uq_idempotency_records_merchant_id_idempotency_key"):
        new_record(session)


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"card_profile_id": "XX-99"}, "fk_payments_card_profile_id_card_profiles"),
        ({"amount_minor": 0}, "ck_payments_amount_positive"),
        ({"currency": "usd"}, "ck_payments_currency_code"),
        ({"status": "REFUNDED"}, "ck_payments_status_known"),
        ({"version": 0}, "ck_payments_version_positive"),
        ({"status": "SUCCEEDED"}, "ck_payments_completed_at_matches_status"),
        ({"completed_at": datetime.now(UTC)}, "ck_payments_completed_at_matches_status"),
    ],
)
def test_bad_payments_are_refused(
    session: Session, changes: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(IntegrityError, match=constraint):
        new_payment(session, **changes)


def test_events_keep_their_order(session: Session) -> None:
    payment = new_payment(session)
    first = PaymentEvent(payment_id=payment.id, event_type="PAYMENT_CREATED", new_state="PENDING")
    session.add(first)
    session.flush()
    second = PaymentEvent(
        payment_id=payment.id,
        event_type="STATUS_CHANGED",
        previous_state="PENDING",
        new_state="PROCESSING",
        details={"processor": "A"},
    )
    session.add(second)
    session.flush()
    assert first.created_at == second.created_at
    assert first.id < second.id


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE payment_events SET new_state = 'FAILED'",
        "DELETE FROM payment_events",
        "TRUNCATE payment_events",
    ],
)
def test_events_cannot_be_changed_or_deleted(session: Session, statement: str) -> None:
    payment = new_payment(session)
    session.add(
        PaymentEvent(payment_id=payment.id, event_type="PAYMENT_CREATED", new_state="PENDING")
    )
    session.flush()
    with pytest.raises(IntegrityError, match="append-only"):
        session.execute(text(statement))


def test_database_and_code_agree_on_the_statuses(session: Session) -> None:
    """Adding a status in payment_state.py without a migration fails here."""
    for status in PaymentStatus:
        new_payment(
            session, status=status, completed_at=datetime.now(UTC) if is_final(status) else None
        )
