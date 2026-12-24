"""Administrative bootstrap controls (actual Unity Catalog tests run in cloud)."""

from unittest.mock import Mock

import pytest

from commerce_lakehouse.bootstrap import provision_namespace
from commerce_lakehouse.config import PipelineConfig

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("catalog_exists", [True, False], ids=["existing", "new"])
def test_bootstrap_provisions_only_selected_namespace(catalog_exists):
    spark = Mock()
    spark.sql.return_value.collect.return_value = [("commerce",)] if catalog_exists else []
    provision_namespace(spark, PipelineConfig(catalog="commerce"))
    commands = [call.args[0] for call in spark.sql.call_args_list]
    expected = ["SHOW CATALOGS"]
    if not catalog_exists:
        expected.append("CREATE CATALOG IF NOT EXISTS `commerce`")
    expected.extend(
        f"CREATE SCHEMA IF NOT EXISTS `commerce`.`{schema}`"
        for schema in ("bronze", "gold", "landing", "monitoring", "silver")
    )
    expected.append("CREATE VOLUME IF NOT EXISTS `commerce`.`landing`.`source_files`")
    assert commands == expected


def test_bootstrap_does_not_silently_fallback_on_permission_failure():
    spark = Mock()
    catalog_list = Mock()
    catalog_list.collect.return_value = [("workspace",)]
    spark.sql.side_effect = [catalog_list, PermissionError("catalog creation denied")]
    with pytest.raises(PermissionError):
        provision_namespace(spark, PipelineConfig(catalog="commerce"))
    assert spark.sql.call_count == 2
