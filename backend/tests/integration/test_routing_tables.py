from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import RoutingDecision
from tests.integration.helpers import new_payment

pytestmark = pytest.mark.integration


def save_decision(session: Session, **changes: Any) -> None:
    values: dict[str, Any] = {
        "routing_policy": "FIRST_ELIGIBLE",
        "eligible_processor_ids": ["b", "c"],
        "excluded_processors": {"a": ["COUNTRY_NOT_SUPPORTED"]},
        "selected_processor_id": "b",
        **changes,
    }
    session.add(RoutingDecision(payment_id=new_payment(session).id, **values))
    session.flush()


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"selected_processor_id": "a"}, "selected_is_eligible"),
        ({"selected_processor_id": None}, "selected_if_any_eligible"),
        ({"eligible_processor_ids": []}, "selected_is_eligible|selected_if_any_eligible"),
        ({"eligible_processor_ids": ["z"], "selected_processor_id": "z"}, "processors"),
    ],
)
def test_impossible_decisions_are_refused(
    session: Session, changes: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(IntegrityError, match=constraint):
        save_decision(session, **changes)


def test_nobody_eligible_and_nobody_selected_is_allowed(session: Session) -> None:
    save_decision(session, eligible_processor_ids=[], selected_processor_id=None)
    assert session.scalar(text("SELECT count(*) FROM routing_decisions WHERE scores IS NULL"))


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE routing_decisions SET selected_processor_id = 'c'",
        "DELETE FROM routing_decisions",
        "TRUNCATE routing_decisions",
    ],
)
def test_decisions_cannot_be_changed_or_deleted(session: Session, statement: str) -> None:
    save_decision(session)
    with pytest.raises(IntegrityError, match="append-only"):
        session.execute(text(statement))
