# Real-Time E-Commerce Order Monitoring Dashboard

**Stack:** Python 3.12 · Apache Kafka 3.9 · PySpark 3.5.5 · Spark Structured Streaming · Flask · HTML/JavaScript · Docker Compose

## What this project does

1. A Python producer generates e-commerce order JSON events and sends them to Kafka topic `orders`.
2. Spark Structured Streaming consumes Kafka messages and parses the JSON schema.
3. Spark filters invalid events and duplicate order IDs.
4. A 2-minute event-time watermark handles late-arriving data and enables state cleanup.
5. Spark computes category/region metrics using 1-minute windows sliding every 30 seconds.
6. `foreachBatch` prints each update to the console and writes an atomic JSON snapshot.
7. Flask serves the dashboard and `/api/metrics`; browser JavaScript refreshes every 3 seconds.

## Requirements

- Docker Desktop with Docker Compose v2
- Internet access on first run (to download container images and the Spark Kafka connector from Maven)
- Python 3.12 is used inside the application container. You do not need to install Python or Kafka locally to run the full stack.

## Run the complete project

Open PowerShell or a terminal in this extracted project directory:

```bash
docker compose up --build
```

Wait for the Kafka, Spark and producer services to start. Open:

- Dashboard: http://localhost:5000
- Metrics API: http://localhost:5000/api/metrics
- Kafka broker (host access): localhost:9092

The producer continuously creates about 2 orders per second. Keep the terminal open to see producer events and Spark micro-batch metrics.

Stop:

```bash
docker compose down
```

Stop and remove stored Kafka volumes (this project does not define a Kafka volume) and reset local Spark state/data:

```bash
docker compose down
```

To reset the local streaming checkpoint and dashboard output, remove the `checkpoints/` and `data/` folders' contents before restarting. Do not remove a checkpoint while its Spark query is running.

## Event JSON schema

```json
{
  "order_id": "uuid",
  "timestamp": "2026-12-14T10:30:00.000Z",
  "category": "Electronics",
  "amount": 249.99,
  "region": "South"
}
```

## Spark aggregation

- Event-time column: parsed from `timestamp`.
- Watermark: 2 minutes.
- Window: 1 minute.
- Slide: 30 seconds.
- Grouping: window, category, region.
- Metrics: distinct order count, sum of revenue, average order value.
- Output mode: update.
- Checkpoint: `/app/checkpoints/orders` (bind-mounted to `./checkpoints`).

The `foreachBatch` callback displays each updated aggregate in the Spark logs and atomically updates `data/latest_metrics.json`. It also saves immutable micro-batch snapshots under `data/history/`. The Flask API reads the latest snapshot.

## Optional: run producer locally

If you already have a Kafka broker at `localhost:9092`, install dependencies and run:

```bash
py -3.12 -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python producer/producer.py
```

On Linux/macOS, activate with `source .venv/bin/activate`.

## Important implementation notes

- Kafka uses a single-node KRaft broker for local development. It is not a production HA cluster.
- Spark's Kafka connector is resolved by Spark's `spark.jars.packages` setting. First startup needs Maven Central access.
- The dashboard totals sum the rows in the latest micro-batch's update output. Sliding windows overlap, so the three headline totals are not lifetime totals and may count the same event in adjacent windows. They are explicitly labelled as latest available window results.
- `countDistinct(order_id)` in a watermark-bounded window aggregation is supported as a bounded aggregation. Watermark state cleanup occurs as event time advances.
- The demo writes JSON snapshots on a local bind mount. For production, use a durable sink such as Kafka, Delta Lake, Apache Iceberg, or a database, and protect the dashboard API.
- If you change the query's stateful logic or source configuration, use a fresh checkpoint directory.
- The sample is a local single-node demonstration. For production, use multiple Kafka brokers, externalized checkpoints on durable storage, a cluster Spark deployment, schema registry/compatibility checks, monitoring, secrets management, and a transactional table sink.

## Troubleshooting

**Docker command not found:** install/start Docker Desktop and enable its Linux container engine.

**Kafka container not healthy:** check `docker compose logs kafka`; ensure port 9092 is not occupied.

**Spark connector download failure:** check internet/Maven Central access, then retry `docker compose up --build`.

**Dashboard says waiting:** inspect `docker compose logs -f order-producer` and `docker compose logs -f spark-dashboard`. Allow at least 1–2 minutes for a window to close and be emitted.

**Reset Spark checkpoint:** stop the stack, remove `checkpoints/orders`, then restart. A reset may replay from the configured Kafka starting offset; the demo uses `startingOffsets=latest` when initializing a new checkpoint.
