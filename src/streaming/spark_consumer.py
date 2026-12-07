import os
import json
import urllib.request
from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import from_json, col, current_timestamp, to_json, struct
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    BooleanType,
)

# 1. Environment & Connection Configuration
KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw_data")
KAFKA_PROCESSED_TOPIC = os.getenv("KAFKA_PROCESSED_TOPIC", "processed_data")
KAFKA_ANOMALIES_TOPIC = os.getenv("KAFKA_ANOMALIES_TOPIC", "anomalies")

FASTAPI_URL = os.getenv("FASTAPI_URL", "http://fastapi_server:8000/predict/anomaly")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres_db")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "airquality_db")
PG_USER = os.getenv("POSTGRES_USER", "eayy")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "my_secure_password123")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# 2. Spark Session with Kafka & PostgreSQL JDBC packages
spark = (
    SparkSession.builder.appName("AirQualityStreamConsumer")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0",
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 3. Input Payload Schema Definition
schema = StructType(
    [
        StructField("sensor_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField(
            "location",
            StructType(
                [
                    StructField("lat", DoubleType(), True),
                    StructField("lon", DoubleType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "measurements",
            StructType(
                [
                    StructField("pm2_5", DoubleType(), True),
                    StructField("pm10", DoubleType(), True),
                    StructField("no2", DoubleType(), True),
                    StructField("o3", DoubleType(), True),
                    StructField("temperature", DoubleType(), True),
                    StructField("humidity", DoubleType(), True),
                ]
            ),
            True,
        ),
        StructField("status", StringType(), True),
    ]
)

# Output Schema matching PostgreSQL table air_quality_measurements
output_schema = StructType(
    [
        StructField("sensor_id", StringType(), False),
        StructField("timestamp", TimestampType(), False),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("pm2_5", DoubleType(), True),
        StructField("pm10", DoubleType(), True),
        StructField("no2", DoubleType(), True),
        StructField("o3", DoubleType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("is_anomaly", BooleanType(), True),
        StructField("processed_at", TimestampType(), True),
    ]
)

# 4. Stream Ingestion from Kafka
raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", KAFKA_RAW_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

# 5. Schema Extraction, Validation, and Normalization
parsed_stream = (
    raw_stream.selectExpr("CAST(value AS STRING) as json_payload")
    .select(from_json(col("json_payload"), schema).alias("data"))
    .select(
        col("data.sensor_id").alias("sensor_id"),
        col("data.timestamp").cast(TimestampType()).alias("timestamp"),
        col("data.location.lat").alias("latitude"),
        col("data.location.lon").alias("longitude"),
        col("data.measurements.pm2_5").alias("pm2_5"),
        col("data.measurements.pm10").alias("pm10"),
        col("data.measurements.no2").alias("no2"),
        col("data.measurements.o3").alias("o3"),
        col("data.measurements.temperature").alias("temperature"),
        col("data.measurements.humidity").alias("humidity"),
        col("data.status").alias("status"),
    )
    .filter(col("sensor_id").isNotNull() & col("timestamp").isNotNull())
    .withColumn("processed_at", current_timestamp())
)


def score_with_fastapi(row):
    """Calls the FastAPI Champion model endpoint for real-time anomaly prediction."""
    ts_val = row["timestamp"]
    ts_str = ts_val.isoformat() + "Z" if hasattr(ts_val, "isoformat") else str(ts_val)

    pm2_5 = float(row["pm2_5"] if row["pm2_5"] is not None else 0.0)
    pm10 = float(row["pm10"] if row["pm10"] is not None else 0.0)
    no2 = float(row["no2"] if row["no2"] is not None else 0.0)
    o3 = float(row["o3"] if row["o3"] is not None else 0.0)
    temperature = float(row["temperature"] if row["temperature"] is not None else 20.0)
    humidity = float(row["humidity"] if row["humidity"] is not None else 50.0)

    payload = {
        "sensor_id": row["sensor_id"],
        "timestamp": ts_str,
        "pm2_5": pm2_5,
        "pm10": pm10,
        "no2": no2,
        "o3": o3,
        "temperature": temperature,
        "humidity": humidity,
    }

    req = urllib.request.Request(
        FASTAPI_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=3) as resp:
            result = json.loads(resp.read().decode("utf-8"))
        return (
            bool(result["is_anomaly"]),
            float(result.get("confidence_score", 0.0)),
            str(result.get("champion_algorithm", "unknown")),
        )
    except Exception as err:
        is_rule_anom = bool(pm2_5 > 35.0 or pm10 > 50.0 or no2 > 90.0)
        print(
            f"[Warning] FastAPI unreachable ({err}). Fallback WHO rule -> is_anomaly={is_rule_anom}",
            flush=True,
        )
        return is_rule_anom, (0.85 if is_rule_anom else 0.15), "rule_based_fallback"


# 6. Micro-batch processing: FastAPI scoring -> PostgreSQL + Kafka (processed_data & anomalies)
def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    rows = batch_df.collect()
    enriched_rows = []

    for row in rows:
        is_anom, conf, model_name = score_with_fastapi(row)
        print(
            f"[Batch {batch_id}] [{row['sensor_id']}] pm2_5={row['pm2_5']} pm10={row['pm10']} "
            f"no2={row['no2']} -> is_anomaly={is_anom} (conf={conf:.4f}, model={model_name})",
            flush=True,
        )
        enriched_rows.append(
            Row(
                sensor_id=row["sensor_id"],
                timestamp=row["timestamp"],
                latitude=row["latitude"],
                longitude=row["longitude"],
                pm2_5=row["pm2_5"],
                pm10=row["pm10"],
                no2=row["no2"],
                o3=row["o3"],
                temperature=row["temperature"],
                humidity=row["humidity"],
                status=row["status"],
                is_anomaly=is_anom,
                processed_at=row["processed_at"],
            )
        )

    enriched_df = spark.createDataFrame(enriched_rows, schema=output_schema)

    # Sink 1: Persist enriched events to PostgreSQL
    enriched_df.write.format("jdbc").option("url", JDBC_URL).option(
        "dbtable", "air_quality_measurements"
    ).option("user", PG_USER).option("password", PG_PASSWORD).option(
        "driver", "org.postgresql.Driver"
    ).mode("append").save()

    # Sink 2: Publish all scored events to Kafka topic: processed_data
    kafka_payload = enriched_df.select(
        col("sensor_id").cast("string").alias("key"),
        to_json(struct("*")).alias("value"),
    )
    kafka_payload.write.format("kafka").option(
        "kafka.bootstrap.servers", KAFKA_SERVER
    ).option("topic", KAFKA_PROCESSED_TOPIC).save()

    # Sink 3: Publish confirmed anomalies to Kafka topic: anomalies
    anomalies_df = enriched_df.filter(col("is_anomaly") == True)
    anomaly_count = anomalies_df.count()
    if anomaly_count > 0:
        anomalies_df.select(
            col("sensor_id").cast("string").alias("key"),
            to_json(struct("*")).alias("value"),
        ).write.format("kafka").option(
            "kafka.bootstrap.servers", KAFKA_SERVER
        ).option("topic", KAFKA_ANOMALIES_TOPIC).save()

    print(
        f"[Batch {batch_id}] Persisted {len(enriched_rows)} rows to PostgreSQL & '{KAFKA_PROCESSED_TOPIC}' "
        f"(anomalies published to '{KAFKA_ANOMALIES_TOPIC}': {anomaly_count}).",
        flush=True,
    )


query = (
    parsed_stream.writeStream.foreachBatch(process_batch)
    .outputMode("append")
    .start()
)

query.awaitTermination()
