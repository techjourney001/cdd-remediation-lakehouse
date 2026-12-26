import json
import os
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "data_generators"))
sys.path.insert(0, str(ROOT / "validation"))


def table(spark, rows, schema):
    """A small DataFrame. Passed as JSON because Spark starts a slow Python process to read Python rows on Windows."""
    from pyspark.sql import functions as F

    columns = [column.split()[0] for column in schema.split(", ")]
    text = json.dumps([dict(zip(columns, row, strict=True)) for row in rows], default=str)
    parsed = F.from_json(F.lit(text), f"array<struct<{schema}>>", {"mode": "FAILFAST"})
    return spark.range(1).select(F.inline(parsed))


# Delta tables need Linux, or a Windows PC set up for Hadoop with the Delta jars on Spark's class path
DELTA_READY = os.name != "nt" or "CDD_DELTA_ON_WINDOWS" in os.environ


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """A small local Spark session. Needs Java 17; without it these tests are skipped, but never in CI."""
    has_java = shutil.which("java") or os.environ.get("JAVA_HOME")
    if not has_java and not os.environ.get("CI"):
        pytest.skip("Java 17 is not installed")

    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.master("local[2]").appName("cdd-tests")
               .config("spark.sql.shuffle.partitions", 2)
               .config("spark.ui.enabled", False)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.warehouse.dir", tmp_path_factory.mktemp("warehouse").as_uri()))
    if DELTA_READY:
        builder = (builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.sources.default", "delta")
                   .config("spark.databricks.delta.snapshotPartitions", 2))
        if os.name != "nt":
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def schema(spark, request):
    """An empty schema for one test, like cdd_dev in Databricks."""
    if not DELTA_READY:
        pytest.skip("Delta tables cannot be written on this Windows PC; CI runs these tests")
    name = request.node.name[:60]
    spark.sql(f"CREATE SCHEMA {name}")
    spark.sql(f"USE {name}")
    yield name
    spark.sql("USE default")
    spark.sql(f"DROP SCHEMA {name} CASCADE")
