import pytest
from sqlalchemy import Engine, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import Base, CardProfile, Product

pytestmark = pytest.mark.integration


def test_shop_sells_a_five_dollar_latte(database_engine: Engine) -> None:
    with Session(database_engine) as session:
        latte = session.scalars(select(Product)).one()
    assert (latte.id, latte.name, latte.price_minor, latte.currency) == (
        "latte",
        "Latte",
        500,
        "USD",
    )


def test_six_card_profiles(database_engine: Engine) -> None:
    with Session(database_engine) as session:
        cards = session.scalars(select(CardProfile)).all()
    assert {(card.id, card.issuer_country, card.network) for card in cards} == {
        ("US-01", "US", "VISA"),
        ("NP-01", "NP", "VISA"),
        ("UK-01", "GB", "MASTERCARD"),
        ("IN-01", "IN", "VISA"),
        ("JP-01", "JP", "MASTERCARD"),
        ("DE-01", "DE", "VISA"),
    }


@pytest.mark.parametrize(
    ("row", "constraint"),
    [
        (
            Product(id="free", name="Free", price_minor=0, currency="USD"),
            "ck_products_price_positive",
        ),
        (
            Product(id="bad", name="Bad", price_minor=100, currency="usd"),
            "ck_products_currency_code",
        ),
        (
            CardProfile(id="XX-01", issuer_country="np", network="VISA"),
            "ck_card_profiles_issuer_country_code",
        ),
        (
            CardProfile(id="XX-02", issuer_country="NP", network="AMEX"),
            "ck_card_profiles_network_known",
        ),
    ],
)
def test_postgres_refuses_bad_rows(database_engine: Engine, row: Base, constraint: str) -> None:
    with Session(database_engine) as session:
        session.add(row)
        with pytest.raises(IntegrityError, match=constraint):
            session.flush()
