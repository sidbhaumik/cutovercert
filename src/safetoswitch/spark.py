"""A Spark session: the platform's own on Databricks, a self-contained one on a laptop."""

from __future__ import annotations

import os
import sys


def get_spark(cores: int = 4):
    from pyspark.sql import SparkSession

    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()
    # Workers must run the same Python as this process, not whichever is first on the path.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    if "JAVA_HOME" not in os.environ:
        import jdk4py  # a Java runtime inside the virtual environment

        os.environ["JAVA_HOME"] = str(jdk4py.JAVA_HOME)
    spark = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("safetoswitch")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(cores))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")  # as on Databricks serverless
        # Spark 3.5's Arrow library fails on Java 21. Plain transfer is fine at demo size.
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
