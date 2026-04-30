from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import List, Optional
from uuid import UUID

from pydantic import BaseModel


class StgUser(BaseModel):
    id: UUID
    name: Optional[str] = None


class StgRestaurant(BaseModel):
    id: UUID
    name: Optional[str] = None


class StgOrderItem(BaseModel):
    product_id: UUID
    product_name: str
    price: Decimal
    qty: int


class StgOrder(BaseModel):
    order_id: UUID
    order_ts: datetime
    order_status: str
    user: StgUser
    restaurant: StgRestaurant
    items: List[StgOrderItem]

    def total_sum(self) -> Decimal:
        total = Decimal("0")
        for it in self.items:
            total += it.price * it.qty
        return total
