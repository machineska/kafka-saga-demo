"""Skema Pydantic untuk struktur envelope event Kafka."""
import uuid

from pydantic import BaseModel


class OrderCreatedEvent(BaseModel):
    """Payload event yang dikonsumsi dari topic order-events."""
    event_type: str
    order_id: uuid.UUID
    amount: float
    customer_id: str | None = None
