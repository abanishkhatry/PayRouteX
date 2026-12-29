from typing import Any

from sqlalchemy.orm import Session

from app.models import Order, Payment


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
