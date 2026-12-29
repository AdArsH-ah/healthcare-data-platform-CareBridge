"""PySpark + Delta Lake session factory for CareBridge Lakehouse.

Optimizations configured:
1. Adaptive Query Execution (AQE) enabled for dynamic shuffle partition coalescing.
2. Broadcast join threshold tuned for clinic dimension (12 rows) to avoid shuffle joins.
3. Kryo serializer for compact shuffle payloads.
4. Delta Lake catalog extensions enabled for MERGE, Time Travel, CDF, OPTIMIZE/Z-ORDER.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

from monitoring.logger import get_logger

logger = get_logger("processing.spark_session")

DEFAULT_JAVA_HOME = "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"


def ensure_java_home() -> Optional[str]:
    if os.environ.get("JAVA_HOME") and Path(os.environ["JAVA_HOME"]).exists():
        return os.environ["JAVA_HOME"]
    if Path(DEFAULT_JAVA_HOME).exists():
        os.environ["JAVA_HOME"] = DEFAULT_JAVA_HOME
        java_bin = str(Path(DEFAULT_JAVA_HOME) / "bin")
        if java_bin not in os.environ.get("PATH", ""):
            os.environ["PATH"] = f"{java_bin}:{os.environ.get('PATH', '')}"
        return DEFAULT_JAVA_HOME
    return None


def get_spark_session(app_name: str = "CareBridge-Lakehouse-ETL"):
    """Create a local SparkSession with Delta Lake extensions enabled."""
    java_home = ensure_java_home()
    if not java_home:
        raise RuntimeError(
            "JAVA_HOME not found. Install OpenJDK 17 or run with the Delta-RS local engine."
        )

    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    logger.info(f"Initialized SparkSession '{app_name}' (version={spark.version}, JAVA_HOME={java_home})")
    return spark
