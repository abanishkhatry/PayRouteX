"""What the catalog endpoints send out. Kept separate from the tables, so a new column stays
private until it is added here."""

from pydantic import BaseModel, ConfigDict


class ProductOut(BaseModel):
    # Lets Pydantic read the values from a Product object instead of a dictionary.
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    price_minor: int
    currency: str


class CardProfileOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    issuer_country: str
    network: str
