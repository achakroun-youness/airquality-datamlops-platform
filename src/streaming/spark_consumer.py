import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when, current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType
)

# 1. Environment & Connection Configuration
KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw_data")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres_db")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "airquality_db")
PG_USER = os.getenv("POSTGRES_USER", "eayy")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "my_secure_password123")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# 2. Spark Session with Kafka & PostgreSQL JDBC packages
spark = SparkSession.builder \
    .appName("AirQualityStreamConsumer") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 3. Payload Schema Definition
schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("location", StructType([
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True)
    ]), True),
    StructField("measurements", StructType([
        StructField("pm2_5", DoubleType(), True),
        StructField("pm10", DoubleType(), True),
        StructField("no2", DoubleType(), True),
        StructField("o3", DoubleType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True)
    ]), True),
    StructField("status", StringType(), True)
])

# 4. Stream Ingestion from Kafka
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# 5. Schema Extraction, Anomaly Detection, and Normalization
parsed_stream = raw_stream.selectExpr("CAST(value AS STRING) as json_payload") \
    .select(from_json(col("json_payload"), schema).alias("data")) \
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
        col("data.status").alias("status")
    ) \
    .withColumn(
        "is_anomaly",
        when((col("pm2_5") > 45.0) | (col("pm10") > 80.0), True).otherwise(False)
    ) \
    .withColumn("processed_at", current_timestamp())

# 6. Micro-batch sink writing directly to PostgreSQL
def write_to_postgres(batch_df, batch_id):
    if not batch_df.isEmpty():
        batch_df.write \
            .format("jdbc") \
            .option("url", JDBC_URL) \
            .option("dbtable", "air_quality_measurements") \
            .option("user", PG_USER) \
            .option("password", PG_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        print(f"[Batch {batch_id}] Successfully persisted {batch_df.count()} records to PostgreSQL.")

query = parsed_stream.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .start()

query.awaitTermination()