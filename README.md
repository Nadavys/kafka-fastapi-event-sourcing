# kafka-fastapi

![Grafana Dashboard](demo/grafana.png)

Kafka with FastAPI using event sourcing and a pure event-driven microservices architecture. Three independent services communicate exclusively through Kafka topics — no direct HTTP calls between services.

---

## What This Project Does

When a client places an order, that order flows through three services via Kafka events:

1. **order-service** receives the HTTP request, publishes an `OrderPlaced` event, and tracks order state
2. **inventory-service** consumes `OrderPlaced`, checks stock, and publishes `InventoryReserved` or `InventoryFailed`
3. **notification-service** consumes the inventory result and publishes `OrderFulfilled` or `OrderFailed`

The order-service subscribes to all of these events and updates its in-memory state accordingly, so `GET /order/{id}` always reflects the current status of an order as it moves through the pipeline.

```
Client
  ↓  POST /order
order-service  ──── OrderPlaced ────────────────────→  order-events topic
                                                              ↓
                                                   inventory-service
                                                   checks stock
                                                   publishes InventoryReserved / InventoryFailed
                                                              ↓
                                                   order-events topic  ←── order-service reads this
                                                              ↓
                                                   notification-service
                                                   logs notification to stdout
                                                   publishes OrderFulfilled / OrderFailed
                                                              ↓
                                                   order-events topic  ←── order-service reads this
```

---

## Key Concepts Demonstrated

### Event Sourcing

Kafka is the source of truth.

On every startup, each service **replays its topic from the beginning** to rebuild its in-memory state. This means:

- Restarting order-service does not lose any orders — they are all reconstructed from `order-events`
- Restarting inventory-service does not reset stock — past reservations are replayed from `inventory-events`

The replay pattern used by every stateful service:

```python
consumer = KafkaConsumer(
    topic,
    group_id=None,              # no committed offsets — always full replay
    auto_offset_reset="earliest",
    consumer_timeout_ms=3000,   # exits after 3s of silence
)
for msg in consumer:
    apply_event(msg.value)
consumer.close()
# then start the live consumer loop
```

### No Direct HTTP Between Services

Services are fully decoupled. inventory-service does not know order-service exists. notification-service does not call inventory-service. Every piece of information travels as a Kafka event.

### Consumer Groups

Each service uses a named consumer group so Kafka tracks its read offset independently:

| Service | Consumer Group |
|---|---|
| inventory-service | `inventory-processors` |
| notification-service | `notification-processors` |
| order-service (live) | `order-service-live` |

### Structured JSON Logging

All services use `shared/logging_config.py` which emits newline-delimited JSON logs:

```json
{"ts": "2026-05-29T22:00:00.000Z", "service": "order-service", "level": "INFO", "msg": "order placed", "order_id": "abc123", "item": "laptop", "quantity": 1}
```

Extra fields (`order_id`, `event_type`, `item`, `quantity`, `status`, `reason`) are included when passed to the logger, making logs machine-parseable.

---

## Architecture

### Services

| Service | Port | Role |
|---|---|---|
| order-service | 8000 | HTTP entry point. Publishes `OrderPlaced`. Tracks all order state via event replay. |
| inventory-service | 8001 | Manages stock. Consumes `OrderPlaced`, publishes reservation result. |
| notification-service | 8002 | Mock notifier. Logs to stdout. Publishes terminal order outcome. |
| kafka | 9092 / 29092 | Apache Kafka 4.0 in KRaft mode (no Zookeeper). |
| kafka-ui | 8081 | Web UI for browsing topics, messages, consumer groups. |
| kafka-exporter | 9308 (internal) | Scrapes Kafka broker and exposes Prometheus metrics. |
| prometheus | 9090 | Scrapes kafka-exporter every 15s and stores time-series data. |
| grafana | 3000 | Visualizes Prometheus data. Prometheus datasource is pre-wired. |

### Kafka Topics

| Topic | Partitions | Purpose |
|---|---|---|
| `order-events` | 3 | All order state transitions. The single source of truth for order state. |
| `inventory-events` | 3 | Inventory reservation results. Used by inventory-service to rebuild stock on startup. |

### Event Types (all on `order-events`)

| Event | Published By | Meaning |
|---|---|---|
| `OrderPlaced` | order-service | New order received from client |
| `InventoryReserved` | inventory-service | Stock confirmed, order proceeding |
| `InventoryFailed` | inventory-service | Out of stock or unknown item |
| `OrderFulfilled` | notification-service | Notification sent, order complete |
| `OrderFailed` | notification-service | Failure notification sent |

### Order Status Flow

```
received → reserved → fulfilled
         ↘ failed
```

### Inventory (hardcoded initial stock)

```
laptop:  5
phone:   10
tablet:  3
monitor: 0   ← always fails
```

### Data Model

```python
# Request body for POST /order
class Order:
    order_id:   UUID      # auto-generated
    item:       str
    quantity:   int
    status:     str       # received | reserved | failed | fulfilled
    created_at: datetime

# Every Kafka message
class OrderEvent:
    event_id:   UUID      # auto-generated
    event_type: str       # see event types table above
    order_id:   UUID
    item:       str
    quantity:   int
    payload:    dict      # extra context: reason, stock_remaining, etc.
    timestamp:  datetime
```

---

## Project Structure

```
kafka-fastapi/
├── docker-compose.yml
├── pyproject.toml              # uv workspace root; defines "uv run order" script
├── scripts/
│   └── order.py                # Random order generator (uv run order)
├── monitoring/
│   ├── prometheus.yml          # Scrape config (kafka-exporter every 15s)
│   └── grafana/
│       └── provisioning/
│           ├── datasources/
│           │   └── prometheus.yml        # Auto-wires Prometheus as default datasource
│           └── dashboards/
│               ├── dashboards.yml        # Tells Grafana where to find dashboard JSON
│               └── kafka-fastapi.json    # Auto-provisioned Kafka overview dashboard
├── shared/
│   ├── models.py               # Order and OrderEvent Pydantic models
│   └── logging_config.py       # Structured JSON logger (get_logger) used by all services
├── order-service/
│   ├── Dockerfile
│   ├── main.py                 # FastAPI app + event sourcing replay + live consumer
│   └── pyproject.toml
├── inventory-service/
│   ├── Dockerfile
│   ├── service.py              # Stock management + Kafka consumer/producer
│   └── pyproject.toml
└── notification-service/
    ├── Dockerfile
    ├── service.py              # Mock notifier — stdout only
    └── pyproject.toml
```

---

## Running the Project

**Requirements:** Docker and Docker Compose.

**Start everything:**
```bash
docker compose up --build
```

Wait until you see all three replay lines in the logs:
```
order-service        | [order-service] Replay complete — 0 orders loaded
inventory-service    | [inventory-service] Replay complete — stock: {...}
notification-service | [notification-service] Replay complete — 0 past notifications loaded
```

**Stop everything:**
```bash
docker compose down
```

**Rebuild a single service:**
```bash
docker compose up --build order-service
```

**View logs:**
```bash
docker compose logs -f order-service
docker compose logs -f inventory-service
docker compose logs -f notification-service
```

---

## API Reference

### order-service (port 8000)

| Method | Path | Description |
|---|---|---|
| GET | `/health` | Health check |
| POST | `/order?item=<item>&quantity=<n>` | Place a new order |
| GET | `/order/{order_id}` | Get current order status |

**Place an order:**
```bash
curl -X POST "http://localhost:8000/order?item=laptop&quantity=1"
# → {"order_id": "abc123..."}
```

**Check order status:**
```bash
curl http://localhost:8000/order/<order-id>
# → {"order_id": "...", "item": "laptop", "quantity": 1, "status": "fulfilled"}
```

### inventory-service (port 8001)

| Method | Path | Description |
|---|---|---|
| GET | `/health` | Health check |
| GET | `/stock` | Current stock levels |
| GET | `/stats` | Count of reserved vs failed orders |

```bash
curl http://localhost:8001/stock
# → {"laptop": 4, "phone": 10, "tablet": 3, "monitor": 0}

curl http://localhost:8001/stats
# → {"reserved": 1, "failed": 0}
```

### notification-service (port 8002)

| Method | Path | Description |
|---|---|---|
| GET | `/health` | Health check |
| GET | `/notifications` | Last 50 notification records |

```bash
curl http://localhost:8002/notifications
```

### Swagger UI

| Service | URL |
|---|---|
| order-service | http://localhost:8000/docs |
| inventory-service | http://localhost:8001/docs |
| notification-service | http://localhost:8002/docs |

---

## Manual Test Walkthrough

### 1. Happy path — in-stock order

```bash
# Place order
curl -X POST "http://localhost:8000/order?item=laptop&quantity=1"
# → {"order_id": "abc123..."}

# Wait 2-3 seconds for events to propagate, then check status
curl http://localhost:8000/order/abc123...
# → {"status": "fulfilled"}

# Confirm stock decremented
curl http://localhost:8001/stock
# → {"laptop": 4, ...}  (was 5)

# Confirm notification recorded
curl http://localhost:8002/notifications
# → [{..., "event_type": "OrderFulfilled"}]
```

### 2. Failure path — out of stock

```bash
curl -X POST "http://localhost:8000/order?item=monitor&quantity=1"
# monitor stock is 0, so:
curl http://localhost:8000/order/<order-id>
# → {"status": "failed"}
```

### 3. Failure path — unknown item

```bash
curl -X POST "http://localhost:8000/order?item=spaceship&quantity=1"
curl http://localhost:8000/order/<order-id>
# → {"status": "failed"}
```

### 4. Event sourcing — restart test

This proves Kafka is the source of truth, not in-memory state:

```bash
# Place an order and note the order_id
curl -X POST "http://localhost:8000/order?item=laptop&quantity=1"

# Restart order-service (wipes all in-memory state)
docker compose restart order-service

# Wait for replay to complete (~5 seconds), then query the old order
curl http://localhost:8000/order/<order-id>
# → still returns "fulfilled" — rebuilt from Kafka replay
```

### 5. Watch live events in Kafka UI

Open http://localhost:8081, go to **Topics → order-events → Messages**.

Place an order and watch the three events appear in sequence:
`OrderPlaced → InventoryReserved → OrderFulfilled`

### 6. Watch notification logs live

```bash
docker compose logs -f notification-service
```

Place orders and watch the mock notifications print:
```
[NOTIFICATION] Order abc123 CONFIRMED — laptop reserved successfully
[NOTIFICATION] Order def456 FAILED — out of stock
```

---

## Scripts

### Generate a random order

```bash
uv run order
# → placed: keyboard x3  →  a1b2c3d4-...
```

Picks a random item and quantity (1–5) and posts to `http://localhost:8000/order`. Requires the stack to be running.

Items in the pool: `laptop`, `phone`, `headphones`, `keyboard`, `monitor`, `mouse`, `webcam`, `charger`, `tablet`, `speaker`.

> Note: `monitor` has 0 stock — orders for it will reach `status: failed`, which is useful for exercising the failure path.

---

## Monitoring

The stack ships with Prometheus and Grafana pre-configured. No setup required.

| Service | URL | Credentials |
|---|---|---|
| Prometheus | http://localhost:9090 | — |
| Grafana | http://localhost:3000 | admin / admin |

### What's pre-wired

Grafana starts with:
- **Prometheus** auto-provisioned as the default datasource
- **Kafka — kafka-fastapi** dashboard pre-loaded in the **Kafka** folder

Open http://localhost:3000 → **Dashboards → Kafka → Kafka — kafka-fastapi**.

The dashboard includes: broker health, total consumer lag, per-group lag stats, message rate, and partition offsets — all scoped to this project's consumer groups and topics.

### Key metrics (via kafka-exporter)

| Metric | What it shows |
|---|---|
| `kafka_brokers` | Number of active brokers |
| `kafka_consumergroup_lag` | Unprocessed messages per consumer group / partition |
| `kafka_consumergroup_current_offset` | Current offset per group / partition |
| `kafka_topic_partition_current_offset` | Latest offset per topic / partition |
| `kafka_topic_partitions` | Partition count per topic |

### Quick Prometheus queries

```promql
# Is the broker up?
kafka_brokers

# Consumer group lag across all groups
kafka_consumergroup_lag

# Lag for a specific group
kafka_consumergroup_lag{consumergroup="order-service-live"}
```

Open http://localhost:9090/graph, paste any query above, and click **Execute**.

### Import an additional community dashboard (optional)

The community dashboard ID **7589** adds extra panels beyond the built-in one:

1. Open http://localhost:3000 and log in (`admin` / `admin`)
2. Go to **Dashboards → Import**
3. Enter dashboard ID **7589** → **Load**
4. Select **Prometheus** as the datasource → **Import**

### Consumer groups in this project

| Consumer Group | Service |
|---|---|
| `inventory-processors` | inventory-service |
| `notification-processors` | notification-service |
| `order-service-live` | order-service |

---

## Kafka Ports

| Port | Purpose |
|---|---|
| `9092` | External — host machine to Kafka |
| `29092` | Internal — container to container |
| `9093` | Controller — KRaft internal only |

Use `localhost:9092` from your host machine.
Use `kafka:29092` from inside Docker containers (set via `KAFKA_BOOTSTRAP_SERVERS` env var).

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |

---

## Local Development (without Docker)

Requires Kafka running locally on `localhost:9092`.

```bash
# order-service
cd order-service
uv run uvicorn main:app --reload --port 8000

# inventory-service
cd inventory-service
uv run python service.py

# notification-service
cd notification-service
uv run python service.py
```
