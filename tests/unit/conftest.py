import pytest


@pytest.fixture(scope="session")
def spark():
    """Local Spark + Delta, shared by every Spark test (one JVM per test run)."""
    delta = pytest.importorskip("delta")
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("divvy_rti_tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        # Delta jars resolve from Maven Central; Google's mirror is the fallback (CI 2026-12-05: Central "not found")
        .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2")
    )
    session = delta.configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
