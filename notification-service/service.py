import json
import os
import sys
import threading
from collections import deque

from fastapi import FastAPI
from kafka import KafkaConsumer, KafkaProducer
import uvicorn

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from shared.models import OrderEvent
from shared.logging_config import get_logger

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

app = FastAPI(title="Notification Service", version="1.0.0")
logger = get_logger("notification-service")

notifications: deque[dict] = deque(maxlen=50)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode(),
    key_serializer=lambda k: str(k).encode(),
)


def send_notification(order_id: str, event_type: str, item: str, payload: dict) -> str:
    """Mock notification — logs to stdout only."""
    if event_type == "InventoryReserved":
        msg = f"Order {order_id} CONFIRMED — {item} reserved successfully"
    else:
        reason = payload.get("reason", "unknown reason")
        msg = f"Order {order_id} FAILED — {reason}"
    logger.info(
        f"[NOTIFICATION] {msg}",
        extra={"order_id": order_id, "event_type": event_type, "item": item},
    )
    return msg


def apply_notification_event(event: dict):
    etype = event.get("event_type")
    if etype in ("OrderFulfilled", "OrderFailed"):
        notifications.append({
            "order_id": event["order_id"],
            "event_type": etype,
            "item": event["item"],
            "timestamp": event["timestamp"],
        })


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
        apply_notification_event(msg.value)
    consumer.close()
    logger.info("Replay complete", extra={"status": f"{len(notifications)} past notifications loaded"})


def process_event(event: dict):
    order_id = event["order_id"]
    item = event["item"]
    quantity = event["quantity"]
    etype = event["event_type"]
    payload = event.get("payload", {})

    if etype == "InventoryReserved":
        logger.info(
            "InventoryReserved received",
            extra={"order_id": order_id, "event_type": etype, "item": item},
        )
        msg = send_notification(order_id, etype, item, payload)
        result_type = "OrderFulfilled"
    elif etype == "InventoryFailed":
        logger.warning(
            "InventoryFailed received",
            extra={
                "order_id": order_id,
                "event_type": etype,
                "item": item,
                "reason": payload.get("reason"),
            },
        )
        msg = send_notification(order_id, etype, item, payload)
        result_type = "OrderFailed"
    else:
        return

    result = OrderEvent(
        event_type=result_type,
        order_id=order_id,
        item=item,
        quantity=quantity,
        payload={"notification": msg},
    )
    result_dict = result.model_dump(mode="json")
    notifications.append({
        "order_id": order_id,
        "event_type": result_type,
        "item": item,
        "timestamp": result_dict["timestamp"],
    })
    producer.send("order-events", key=str(order_id), value=result_dict)
    producer.flush()
    logger.info(
        f"{result_type} published",
        extra={"order_id": order_id, "event_type": result_type},
    )


def live_consumer():
    consumer = KafkaConsumer(
        "order-events",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="notification-processors",
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    for msg in consumer:
        event = msg.value
        if event.get("event_type") in ("InventoryReserved", "InventoryFailed"):
            process_event(event)


@app.on_event("startup")
def startup():
    replay_state()
    t = threading.Thread(target=live_consumer, daemon=True)
    t.start()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/notifications")
def get_notifications():
    return list(notifications)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8002)
