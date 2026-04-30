from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Optional
from uuid import UUID

from pydantic import BaseModel


class DdsOrderEvent(BaseModel):
    order_id: UUID
    order_ts: datetime
    report_date: date
    order_status: str

    user_id: UUID
    user_name: Optional[str] = None

    restaurant_id: UUID
    restaurant_name: Optional[str] = None

    total_sum: Decimal
