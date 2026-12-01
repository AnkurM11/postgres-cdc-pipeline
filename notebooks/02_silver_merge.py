# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: apply Bronze changes with MERGE
# MAGIC Keeps `customers_silver` in sync with `public.customers` in PostgreSQL, including deletes.
# MAGIC Reads only from Bronze, so it needs no Event Hubs credentials.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
SCHEMA = "cdc"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.customers_bronze"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.customers_silver"
SILVER_CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/customers_silver"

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

display(spark.table(SILVER_TABLE).orderBy("customer_id"))