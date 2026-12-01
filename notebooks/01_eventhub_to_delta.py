# Databricks notebook source
# MAGIC %md
# MAGIC # Event Hubs → Delta (Bronze → Silver)
# MAGIC Debezium change events are appended to Bronze, then merged into Silver
# MAGIC so it mirrors `public.customers` in PostgreSQL, including deletes.

# COMMAND ----------
#import os
#os.environ["EH_LISTEN_CONN_STR"] = "Spark listen endpoint from eventhub"

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType
from pyspark.sql.window import Window

import os

# Provided at runtime, never committed. In production: dbutils.secrets.get(scope="cdc", key="eh-listen-connection-string")
EH_CONNECTION_STRING = os.environ.get("EH_LISTEN_CONN_STR", "")
if EH_CONNECTION_STRING == "":
    raise ValueError("EH_LISTEN_CONN_STR is not set")

EH_NAMESPACE = "ankur-treasury-ns"
EH_TOPIC = "customers-cdc"

CATALOG = "workspace"
SCHEMA = "cdc"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.customers_bronze"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.customers_silver"

CHECKPOINT_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"
BRONZE_CHECKPOINT = f"{CHECKPOINT_ROOT}/customers_bronze"
SILVER_CHECKPOINT = f"{CHECKPOINT_ROOT}/customers_silver"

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

# MAGIC %md
# MAGIC ## Bronze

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
        customer_id     INT NOT NULL,
        full_name       STRING,
        email           STRING,
        status          STRING,
        updated_at      TIMESTAMP,
        _last_op        STRING,
        _source_lsn     BIGINT,
        _source_ts      TIMESTAMP,
        _processed_at   TIMESTAMP
    )
    USING DELTA
""")

# COMMAND ----------

def upsert_to_silver(batch_df, batch_id):
    changes = (
        batch_df
        .filter(F.col("op").isin("r", "c", "u", "d"))
        .select(
            # delete events only carry the key in "before"
            F.coalesce(F.col("after.customer_id"), F.col("before.customer_id")).alias("customer_id"),
            F.col("after.full_name").alias("full_name"),
            F.col("after.email").alias("email"),
            F.col("after.status").alias("status"),
            F.expr("timestamp_micros(after.updated_at)").alias("updated_at"),
            F.col("op"),
            F.col("source_lsn"),
            F.expr("timestamp_millis(source_ts_ms)").alias("source_ts"),
            F.col("kafka_offset"),
        )
    )

    # keep only the latest change per customer in this batch
    latest_first = Window.partitionBy("customer_id").orderBy(
        F.col("source_lsn").desc(),
        F.col("kafka_offset").desc(),
    )
    latest_changes = (
        changes
        .withColumn("row_rank", F.row_number().over(latest_first))
        .filter(F.col("row_rank") == 1)
        .drop("row_rank")
    )

    latest_changes.createOrReplaceTempView("latest_changes")

    # LSN check skips replayed/older events, so re-processing a batch is safe
    batch_df.sparkSession.sql(f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING latest_changes AS source
        ON target.customer_id = source.customer_id

        WHEN MATCHED AND source.op = 'd' AND source.source_lsn > target._source_lsn THEN
            DELETE

        WHEN MATCHED AND source.op <> 'd' AND source.source_lsn > target._source_lsn THEN
            UPDATE SET
                target.full_name     = source.full_name,
                target.email         = source.email,
                target.status        = source.status,
                target.updated_at    = source.updated_at,
                target._last_op      = source.op,
                target._source_lsn   = source.source_lsn,
                target._source_ts    = source.source_ts,
                target._processed_at = current_timestamp()

        WHEN NOT MATCHED AND source.op <> 'd' THEN
            INSERT (customer_id, full_name, email, status, updated_at,
                    _last_op, _source_lsn, _source_ts, _processed_at)
            VALUES (source.customer_id, source.full_name, source.email, source.status,
                    source.updated_at, source.op, source.source_lsn, source.source_ts,
                    current_timestamp())
    """)

# COMMAND ----------

silver_query = (
    spark.readStream
    .table(BRONZE_TABLE)
    .writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", SILVER_CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)

silver_query.awaitTermination()

# COMMAND ----------

display(
    spark.table(BRONZE_TABLE)
    .select("op", "kafka_key", "kafka_partition", "kafka_offset", "source_lsn", "before", "after")
    .orderBy("source_lsn", "kafka_offset")
)

# COMMAND ----------

display(spark.table(SILVER_TABLE).orderBy("customer_id"))