import json
import os
import sys
import threading

from fastapi import FastAPI
from kafka import KafkaConsumer, KafkaProducer
import uvicorn

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from shared.models import OrderEvent
from shared.logging_config import get_logger

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

app = FastAPI(title="Inventory Service", version="1.0.0")
logger = get_logger("inventory-service")

INITIAL_STOCK = {"laptop": 5, "phone": 10, "tablet": 3, "monitor": 0}
stock: dict[str, int] = dict(INITIAL_STOCK)
stats = {"reserved": 0, "failed": 0}

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode(),
    key_serializer=lambda k: str(k).encode(),
)


def apply_inventory_event(event: dict):
    if event["event_type"] == "InventoryReserved":
        item = event["item"]
        qty = event["quantity"]
        if item in stock:
            stock[item] = max(0, stock[item] - qty)
        stats["reserved"] += 1
    elif event["event_type"] == "InventoryFailed":
        stats["failed"] += 1


def replay_state():
    consumer = KafkaConsumer(
        "inventory-events",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=None,
        auto_offset_reset="earliest",
        consumer_timeout_ms=3000,
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    for msg in consumer:
        apply_inventory_event(msg.value)
    consumer.close()
    logger.info("Replay complete", extra={"status": str(stock)})


def process_order(event: dict):
    order_id = event["order_id"]
    item = event["item"]
    quantity = event["quantity"]

    if item in stock and stock[item] >= quantity:
        stock[item] -= quantity
        result = OrderEvent(
            event_type="InventoryReserved",
            order_id=order_id,
            item=item,
            quantity=quantity,
            payload={"stock_remaining": stock[item]},
        )
        stats["reserved"] += 1
        logger.info(
            "InventoryReserved",
            extra={
                "order_id": order_id,
                "event_type": "InventoryReserved",
                "item": item,
                "quantity": quantity,
                "status": f"stock_remaining={stock[item]}",
            },
        )
    else:
        reason = "out of stock" if item in stock else f"unknown item '{item}'"
        result = OrderEvent(
            event_type="InventoryFailed",
            order_id=order_id,
            item=item,
            quantity=quantity,
            payload={"reason": reason},
        )
        stats["failed"] += 1
        logger.warning(
            "InventoryFailed",
            extra={
                "order_id": order_id,
                "event_type": "InventoryFailed",
                "item": item,
                "quantity": quantity,
                "reason": reason,
            },
        )

    event_dict = result.model_dump(mode="json")
    producer.send("order-events", key=str(order_id), value=event_dict)
    producer.send("inventory-events", key=str(order_id), value=event_dict)
    producer.flush()


def live_consumer():
    consumer = KafkaConsumer(
        "order-events",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="inventory-processors",
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    for msg in consumer:
        event = msg.value
        if event.get("event_type") == "OrderPlaced":
            logger.info(
                "OrderPlaced received",
                extra={
                    "order_id": event.get("order_id"),
                    "event_type": "OrderPlaced",
                    "item": event.get("item"),
                    "quantity": event.get("quantity"),
                },
            )
            process_order(event)


@app.on_event("startup")
def startup():
    replay_state()
    t = threading.Thread(target=live_consumer, daemon=True)
    t.start()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/stock")
def get_stock():
    return stock


@app.get("/stats")
def get_stats():
    return stats


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8001)
