from collections.abc import Awaitable, Callable
from typing import Any

from sqlalchemy.orm import Session

from app.models import Order, Payment
from app.processors.adapter import Charge, ChargeOutcome, ChargeResult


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


class PretendProcessors:
    """Stands in for the real processors. Approves everything unless told otherwise."""

    def __init__(self) -> None:
        self.result = ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-1")
        self.calls: list[tuple[str, Charge]] = []
        # Runs during the call, to look at or change things at that moment.
        self.during_call: Callable[[], Awaitable[None]] | None = None

    async def authorize(self, processor_id: str, charge: Charge) -> ChargeResult:
        self.calls.append((processor_id, charge))
        if self.during_call is not None:
            await self.during_call()
        return self.result

    async def look_up(self, processor_id: str, charge: Charge) -> ChargeResult | None:
        raise NotImplementedError
