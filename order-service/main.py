import json
import os
import sys
import threading

from fastapi import FastAPI, HTTPException
from kafka import KafkaConsumer, KafkaProducer

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from shared.models import Order, OrderEvent
from shared.logging_config import get_logger

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

app = FastAPI(title="Order Service", version="1.0.0")
logger = get_logger("order-service")

orders: dict[str, dict] = {}

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode(),
    key_serializer=lambda k: str(k).encode(),
)


def apply_event(event: dict):
    order_id = event["order_id"]
    etype = event["event_type"]
    if etype == "OrderPlaced":
        orders[order_id] = {
            "order_id": order_id,
            "item": event["item"],
            "quantity": event["quantity"],
            "status": "received",
        }
    elif etype == "InventoryReserved":
        if order_id in orders:
            orders[order_id]["status"] = "reserved"
    elif etype == "InventoryFailed":
        if order_id in orders:
            orders[order_id]["status"] = "failed"
    elif etype == "OrderFulfilled":
        if order_id in orders:
            orders[order_id]["status"] = "fulfilled"
    elif etype == "OrderFailed":
        if order_id in orders:
            orders[order_id]["status"] = "failed"


def replay_state():
    consumer = KafkaConsumer(
        "order-events",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=None,
        auto_offset_reset="earliest",
        consumer_timeout_ms=3000,
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    for msg in consumer:
        apply_event(msg.value)
    consumer.close()
    logger.info("Replay complete", extra={"status": f"{len(orders)} orders loaded"})


def live_consumer():
    consumer = KafkaConsumer(
        "order-events",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="order-service-live",
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    for msg in consumer:
        event = msg.value
        logger.info(
            "event received",
            extra={
                "order_id": event.get("order_id"),
                "event_type": event.get("event_type"),
            },
        )
        apply_event(event)


@app.on_event("startup")
def startup():
    replay_state()
    t = threading.Thread(target=live_consumer, daemon=True)
    t.start()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/order")
def create_order(item: str, quantity: int):
    order = Order(item=item, quantity=quantity)
    event = OrderEvent(
        event_type="OrderPlaced",
        order_id=order.order_id,
        item=order.item,
        quantity=order.quantity,
    )
    event_dict = event.model_dump(mode="json")
    producer.send("order-events", key=str(order.order_id), value=event_dict)
    producer.flush()
    logger.info(
        "OrderPlaced",
        extra={
            "order_id": str(order.order_id),
            "event_type": "OrderPlaced",
            "item": order.item,
            "quantity": order.quantity,
        },
    )
    return {"order_id": str(order.order_id)}


@app.get("/order/{order_id}")
def get_order(order_id: str):
    if order_id not in orders:
        logger.warning("order not found", extra={"order_id": order_id})
        raise HTTPException(status_code=404, detail="Order not found")
    return orders[order_id]
