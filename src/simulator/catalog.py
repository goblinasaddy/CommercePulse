"""Deterministic Olist-style entity catalog and mutable inventory/order state."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from decimal import Decimal

BRAZIL_STATES: tuple[str, ...] = (
    "SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "PE", "CE", "PA", "ES", "MT", "MS",
)

CATEGORIES: tuple[str, ...] = (
    "cama_mesa_banho",
    "beleza_saude",
    "esporte_lazer",
    "moveis_decoracao",
    "informatica_acessorios",
    "utilidades_domesticas",
    "relogios_presentes",
    "telefonia",
    "automotivo",
    "brinquedos",
)


def _hex32(rng: random.Random) -> str:
    return f"{rng.getrandbits(128):032x}"


@dataclass(frozen=True)
class CustomerProfile:
    customer_id: str
    state: str


@dataclass
class ProductCatalogItem:
    product_id: str
    seller_id: str
    category_name: str
    unit_price: Decimal
    freight_value: Decimal
    stock_level: int


@dataclass
class OrderLifecycleState:
    order_id: str
    customer: CustomerProfile
    items: list[tuple[ProductCatalogItem, int]]  # (product, qty)
    total_amount: Decimal
    payment_type: str
    payment_installments: int
    stage: str = "created"  # created -> payment_initiated -> payment_completed -> stock_reserved -> stock_decreased -> shipped -> delivered | cancelled
    refunded: bool = False


class EntityCatalog:
    """Generates consistent Olist-shaped customers, sellers, products, and tracks active orders."""

    def __init__(
        self,
        rng: random.Random,
        *,
        num_customers: int = 300,
        num_sellers: int = 40,
        num_products: int = 120,
    ) -> None:
        self.customers: list[CustomerProfile] = [
            CustomerProfile(customer_id=_hex32(rng), state=rng.choice(BRAZIL_STATES))
            for _ in range(num_customers)
        ]
        self.sellers: list[str] = [_hex32(rng) for _ in range(num_sellers)]
        self.products: list[ProductCatalogItem] = []
        for _ in range(num_products):
            price = Decimal(f"{rng.randint(15, 650)}.{rng.choice(['00', '50', '90', '99'])}")
            freight = Decimal(f"{rng.randint(8, 45)}.{rng.choice(['00', '25', '50', '80'])}")
            self.products.append(
                ProductCatalogItem(
                    product_id=_hex32(rng),
                    seller_id=rng.choice(self.sellers),
                    category_name=rng.choice(CATEGORIES),
                    unit_price=price,
                    freight_value=freight,
                    stock_level=rng.randint(25, 120),
                )
            )
        self.orders: list[OrderLifecycleState] = []
        self.refundable_orders: list[OrderLifecycleState] = []
