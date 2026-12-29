# CareBridge Azure Databricks PySpark + Delta Lake Reference Notebook
# Deployment Blueprint (local simulation runs the identical contracts via deltalake/delta-rs)

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

STORAGE_ROOT = "abfss://carebridge-lakehouse@stcarebridgedev001.dfs.core.windows.net"

def run_billing_silver_merge(spark, batch_id: str):
    """Example PySpark Bronze -> Silver Delta MERGE with broadcast join optimization."""
    bronze_bill = spark.read.format("delta").load(f"{STORAGE_ROOT}/bronze/billing")
    silver_visits = spark.read.format("delta").load(f"{STORAGE_ROOT}/silver/visits")
    clinics = spark.read.format("delta").load(f"{STORAGE_ROOT}/silver/clinics")

    # Standardise columns and types
    std = (
        bronze_bill
        .withColumn("bill_id", F.upper(F.trim(F.col("bill_id"))))
        .withColumn("visit_id", F.upper(F.trim(F.col("visit_id"))))
        .withColumn("gross_amount", F.col("gross_amount").cast("double"))
        .withColumn("discount_amount", F.col("discount_amount").cast("double"))
        .withColumn("net_amount", F.col("net_amount").cast("double"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("bill_month", F.date_format(F.to_date("bill_date"), "yyyy-MM"))
    )

    # Critical validation split
    valid_mask = (
        F.col("bill_id").isNotNull()
        & F.col("updated_at").isNotNull()
        & (F.col("net_amount") >= 0)
        & (F.col("gross_amount") >= 0)
    )
    rejected = std.filter(~valid_mask).withColumn("rejection_reason", F.lit("DQ_CRITICAL_FAILURE"))
    rejected.write.format("delta").mode("append").save(f"{STORAGE_ROOT}/quarantine/billing")

    # Deterministic latest-record deduplication per bill_id
    w = Window.partitionBy("bill_id").orderBy(F.col("updated_at").desc_nulls_last(), F.col("_ingested_at_utc").desc())
    dedup = std.filter(valid_mask).withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

    # Referential integrity via join + broadcast clinics dimension (tiny master table)
    valid = dedup.join(silver_visits.select("visit_id", "clinic_id"), "visit_id", "inner")
    enriched = valid.join(F.broadcast(clinics.select("clinic_id", "city")), "clinic_id", "left")

    target_path = f"{STORAGE_ROOT}/silver/billing"
    if DeltaTable.isDeltaTable(spark, target_path):
        dt = DeltaTable.forPath(spark, target_path)
        (
            dt.alias("t")
            .merge(enriched.alias("s"), "t.bill_id = s.bill_id")
            .whenMatchedUpdateAll(condition="s.updated_at >= t.updated_at")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        enriched.write.format("delta").partitionBy("bill_month").mode("overwrite").save(target_path)

    # Databricks maintenance (OPTIMIZE + ZORDER)
    spark.sql(f"OPTIMIZE delta.`{target_path}` ZORDER BY (bill_id, visit_id)")
    # Enable Change Data Feed for downstream consumers
    spark.sql(f"ALTER TABLE delta.`{target_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
