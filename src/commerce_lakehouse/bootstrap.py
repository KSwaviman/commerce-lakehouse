"""Idempotent administrative setup; no business transformations in SQL."""

from pyspark.sql import SparkSession

from commerce_lakehouse.config import SCHEMAS, PipelineConfig


def provision_namespace(spark: SparkSession, config: PipelineConfig) -> None:
    """Create the selected catalog, layer schemas and managed landing volume."""
    catalog = config.catalog  # PipelineConfig validates the identifier.
    existing = {row[0].lower() for row in spark.sql("SHOW CATALOGS").collect()}
    if catalog.lower() not in existing:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
    for schema in sorted(SCHEMAS):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`landing`.`source_files`")
