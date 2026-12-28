import pytest
from httpx import AsyncClient

pytestmark = pytest.mark.integration


async def test_lists_products(client: AsyncClient) -> None:
    response = await client.get("/api/v1/products")
    assert response.status_code == 200
    assert response.json() == [
        {"id": "latte", "name": "Latte", "price_minor": 500, "currency": "USD"}
    ]


async def test_lists_card_profiles(client: AsyncClient) -> None:
    response = await client.get("/api/v1/card-profiles")
    assert response.status_code == 200
    cards = response.json()
    assert [card["id"] for card in cards] == ["DE-01", "IN-01", "JP-01", "NP-01", "UK-01", "US-01"]
    assert cards[3] == {"id": "NP-01", "issuer_country": "NP", "network": "VISA"}


async def test_connections_go_back_to_the_pool(client: AsyncClient) -> None:
    """More requests than the pool has connections (15), so a leak would time out."""
    for _ in range(20):
        assert (await client.get("/api/v1/products")).status_code == 200


async def test_catalog_is_read_only(client: AsyncClient) -> None:
    assert (await client.post("/api/v1/products", json={})).status_code == 405
