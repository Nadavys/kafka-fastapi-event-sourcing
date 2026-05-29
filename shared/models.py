from pydantic import BaseModel, Field
from uuid import UUID, uuid4
from datetime import datetime, timezone


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Order(BaseModel):
    order_id: UUID = Field(default_factory=uuid4)
    item: str
    quantity: int
    status: str = "received"
    created_at: datetime = Field(default_factory=_utcnow)


class OrderEvent(BaseModel):
    event_id: UUID = Field(default_factory=uuid4)
    event_type: str  # OrderPlaced | InventoryReserved | InventoryFailed | OrderFulfilled | OrderFailed
    order_id: UUID
    item: str
    quantity: int
    payload: dict = {}
    timestamp: datetime = Field(default_factory=_utcnow)