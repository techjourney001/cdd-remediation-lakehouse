import os
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "data_generators"))
sys.path.insert(0, str(ROOT / "validation"))


@pytest.fixture(scope="session")
def spark():
    """A small local Spark session. Needs Java 17; without it these tests are skipped, but never in CI."""
    has_java = shutil.which("java") or os.environ.get("JAVA_HOME")
    if not has_java and not os.environ.get("CI"):
        pytest.skip("Java 17 is not installed")

    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("cdd-tests")
               .config("spark.sql.shuffle.partitions", 2)
               .config("spark.ui.enabled", False)
               .config("spark.sql.session.timeZone", "UTC")
               .getOrCreate())
    yield session
    session.stop()
