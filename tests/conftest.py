"""Shared Spark fixture for isolated local transformation tests.

Cloud storage/Excel integration will use the Databricks-provided Spark session
in a separate suite. Never start an embedded local JVM on Databricks serverless.
"""

import os
import sys

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory):
    """Reuse one small local Spark session across the unit suite."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    warehouse = tmp_path_factory.mktemp("spark_warehouse")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("commerce-lakehouse-tests")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", warehouse.as_uri())
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()
