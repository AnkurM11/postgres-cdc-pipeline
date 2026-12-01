# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: Event Hubs → Delta change log
# MAGIC Appends every Debezium change event as received. Only this notebook needs Event Hubs credentials.

# COMMAND ----------
import os
os.environ["EH_LISTEN_CONN_STR"] = "event-hubs-listen-connection-string"

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType


EH_CONNECTION_STRING = os.environ.get("EH_LISTEN_CONN_STR", "")
if EH_CONNECTION_STRING == "":
    raise ValueError("EH_LISTEN_CONN_STR is not set")

EH_NAMESPACE = "ankur-treasury-ns"
EH_TOPIC = "customers-cdc"

CATALOG = "workspace"
SCHEMA = "cdc"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.customers_bronze"
BRONZE_CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/customers_bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")

# COMMAND ----------

jaas_config = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    'username="$ConnectionString" '
    f'password="{EH_CONNECTION_STRING}";'
)

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": f"{EH_NAMESPACE}.servicebus.windows.net:9093",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": jaas_config,
    "subscribe": EH_TOPIC,
    "startingOffsets": "earliest",
    "failOnDataLoss": "false",  # hub retention is 24h
}

# COMMAND ----------

row_schema = StructType([
    StructField("customer_id", IntegerType()),
    StructField("full_name", StringType()),
    StructField("email", StringType()),
    StructField("status", StringType()),
    StructField("updated_at", LongType()),  # Debezium sends TIMESTAMP as epoch microseconds
])

source_schema = StructType([
    StructField("lsn", LongType()),
    StructField("txId", LongType()),
    StructField("ts_ms", LongType()),
    StructField("snapshot", StringType()),
    StructField("schema", StringType()),
    StructField("table", StringType()),
])

envelope_schema = StructType([
    StructField("before", row_schema),
    StructField("after", row_schema),
    StructField("source", source_schema),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
])

# COMMAND ----------

raw_stream = (
    spark.readStream
    .format("kafka")
    .options(**KAFKA_OPTIONS)
    .load()
)

bronze_df = (
    raw_stream
    .withColumn("kafka_key", F.col("key").cast("string"))
    .withColumn("raw_value", F.col("value").cast("string"))
    .withColumn("event", F.from_json(F.col("raw_value"), envelope_schema))
    .select(
        F.col("event.op").alias("op"),
        F.col("event.before").alias("before"),
        F.col("event.after").alias("after"),
        F.col("event.source.lsn").alias("source_lsn"),
        F.col("event.source.txId").alias("source_tx_id"),
        F.col("event.source.ts_ms").alias("source_ts_ms"),
        F.col("event.source.snapshot").alias("source_snapshot"),
        F.col("kafka_key"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_enqueued_time"),
        F.col("raw_value"),
        F.current_timestamp().alias("bronze_ingested_at"),
    )
)

# availableNow: serverless does not support continuous triggers.
# On a classic cluster use .trigger(processingTime="10 seconds").
bronze_query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", BRONZE_CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(BRONZE_TABLE)
)

bronze_query.awaitTermination()
print(f"Bronze rows: {spark.table(BRONZE_TABLE).count()}")