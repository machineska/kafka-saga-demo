"""Skema Pydantic untuk request/response HTTP."""
import uuid
from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field


class CreateOrderRequest(BaseModel):
    amount: Decimal = Field(gt=0, description="Nominal order, harus > 0")
    customer_id: str | None = None


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    customer_id: str | None
    amount: Decimal
    status: str
    created_at: datetime
    updated_at: datetime
