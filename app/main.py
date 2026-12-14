import json
import os
import threading
from pathlib import Path

from flask import Flask, jsonify, render_template
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", "data"))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "checkpoints/orders")
SNAPSHOT_FILE = OUTPUT_DIR / "latest_metrics.json"

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("category", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("region", StringType(), True),
])

app = Flask(__name__, template_folder="../dashboard/templates")

@app.get("/")
def index():
    return render_template("index.html")

@app.get("/api/metrics")
def metrics():
    if SNAPSHOT_FILE.exists():
        try:
            return jsonify(json.loads(SNAPSHOT_FILE.read_text(encoding="utf-8")))
        except (json.JSONDecodeError, OSError):
            pass
    return jsonify({
        "updated_at": None,
        "windows": [],
        "status": "Waiting for the first completed streaming window"
    })

def start_dashboard():
    app.run(host=os.getenv("DASHBOARD_HOST", "0.0.0.0"),
            port=int(os.getenv("DASHBOARD_PORT", "5000")),
            debug=False, use_reloader=False, threaded=True)

def start_spark_stream():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    Path(CHECKPOINT_DIR).parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("KafkaSparkOrderMonitoring")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        kafka_stream
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(F.from_json("json_value", ORDER_SCHEMA).alias("order"))
        .select("order.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .withColumn("category", F.coalesce(F.col("category"), F.lit("Unknown")))
        .withColumn("region", F.coalesce(F.col("region"), F.lit("Unknown")))
        .filter(
            F.col("order_id").isNotNull() &
            F.col("event_time").isNotNull() &
            F.col("amount").isNotNull() &
            (F.col("amount") >= 0)
        )
        .withWatermark("event_time", "2 minutes")
        .dropDuplicatesWithinWatermark(["order_id"])
    )

    aggregated = (
        parsed
        .groupBy(
            F.window("event_time", "1 minute", "30 seconds"),
            F.col("category"),
            F.col("region")
        )
        .agg(
            F.count("*").alias("total_orders"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
            F.round(F.avg("amount"), 2).alias("average_order_value")
        )
    )

    def publish_batch(batch_df, batch_id):
        rows = batch_df.collect()
        windows = []
        for row in rows:
            windows.append({
                "window_start": row["window"].start.isoformat() + "Z",
                "window_end": row["window"].end.isoformat() + "Z",
                "category": row["category"],
                "region": row["region"],
                "total_orders": int(row["total_orders"]),
                "total_revenue": float(row["total_revenue"] or 0),
                "average_order_value": float(row["average_order_value"] or 0)
            })

        # Console sink for assignment demonstration.
        print(f"\n===== ORDER METRICS - MICRO BATCH {batch_id} =====")
        batch_df.orderBy(F.col("window.start"), F.col("category")).show(
            100, truncate=False
        )

        # Atomic JSON snapshot consumed by the Flask dashboard.
        payload = {
            "updated_at": __import__("datetime").datetime.now(
                __import__("datetime").timezone.utc
            ).isoformat(),
            "batch_id": int(batch_id),
            "windows": windows,
            "status": "Streaming"
        }
        temporary = SNAPSHOT_FILE.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        temporary.replace(SNAPSHOT_FILE)

        # Append immutable micro-batch records for audit/history.
        history_dir = OUTPUT_DIR / "history"
        history_dir.mkdir(parents=True, exist_ok=True)
        history_file = history_dir / f"batch-{batch_id:020d}.json"
        history_tmp = history_file.with_suffix(".tmp")
        history_tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        history_tmp.replace(history_file)

    query = (
        aggregated.writeStream
        .outputMode("update")
        .foreachBatch(publish_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="5 seconds")
        .start()
    )
    print(f"Spark streaming started: kafka={KAFKA_SERVERS}, topic={KAFKA_TOPIC}")
    query.awaitTermination()

if __name__ == "__main__":
    threading.Thread(target=start_dashboard, daemon=True).start()
    start_spark_stream()
