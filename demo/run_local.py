"""The warm path end to end on local Spark + Delta, without Fabric: `make demo`.

Replays the recorded Divvy feed in `tests/fixtures` as one poll a minute (a few stations report a change each minute,
plus one corrupt row), lands it in Bronze with the columns Eventstream adds, then runs the same package code as the
Fabric notebooks: Silver + dead-letter, Gold 15-minute windows, the SCD2 `dim_station` (two daily snapshots, the second
with a rename and a capacity change) and the DQ gate. Exits 1 if a gating check fails.
"""

from __future__ import annotations

import copy
import json
import sys
import tempfile
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from divvy_rti.availability import BRONZE_SCHEMA, Paths, run
from divvy_rti.dim_station import apply_snapshots, rekey_facts
from divvy_rti.dq import deadletter_rate_check, reconciliation_checks, scd2_checks
from divvy_rti.gbfs import parse_station_status, station_information_rows

FIXTURES = Path(__file__).parents[1] / "tests" / "fixtures"
INFO_SCHEMA = T.StructType(
    [
        T.StructField("station_id", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("short_name", T.StringType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("capacity", T.LongType()),
        T.StructField("region_id", T.StringType()),
        T.StructField("address", T.StringType()),
        T.StructField("is_charging", T.BooleanType()),
        T.StructField("raw", T.StringType()),
        T.StructField("feed_last_updated", T.TimestampType()),
        T.StructField("fetched_at", T.TimestampType()),
        T.StructField("snapshot_date", T.DateType()),
    ]
)


def iso(moment: datetime) -> str:
    return moment.isoformat().replace("+00:00", "Z")


def simulated_polls(status: dict, start: datetime, polls: int) -> list[dict]:
    """Bronze rows for `polls` one-minute polls of the recorded feed: each minute every fifth station (rotating) moves
    one bike and reports; the rest repeat their last report, as idle stations do. One corrupt row is replayed twice."""
    stations = copy.deepcopy(status["data"]["stations"])
    rows = []
    for minute in range(polls):
        polled = start + timedelta(minutes=minute)
        for i, station in enumerate(stations):
            if (i + minute) % 5 == 0:
                step = 1 if station["num_docks_available"] > 0 else -1
                station["num_bikes_available"] += step
                station["num_docks_available"] -= step
                station["last_reported"] = int(polled.timestamp()) - 30
        payload = {**status, "last_updated": int(polled.timestamp()) - 20, "data": {"stations": stations}}
        events, _ = parse_station_status(payload, poll_id=f"poll-{minute:03d}", polled_at=iso(polled))
        for event in events:
            rows.append(
                asdict(event)
                | {
                    "EventEnqueuedUtcTime": polled + timedelta(seconds=1),
                    "EventProcessedUtcTime": polled + timedelta(seconds=2),
                    "PartitionId": 0,
                }
            )
    corrupt = rows[0] | {"poll_id": "poll-bad", "num_bikes_available": -1}  # a producer bug the poller never sends
    return [*rows, corrupt, corrupt]


def land_information(spark: SparkSession, path: str, info: dict, at: datetime) -> None:
    info = copy.deepcopy(info) | {"last_updated": int(at.timestamp())}
    _, rows = station_information_rows(info, at)
    for row in rows:
        row["snapshot_date"] = date.fromisoformat(row["snapshot_date"])
    data = [tuple(r[f.name] for f in INFO_SCHEMA.fields) for r in rows]
    spark.createDataFrame(data, INFO_SCHEMA).write.format("delta").mode("append").save(path)


def spark_session() -> SparkSession:
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("divvy_rti_demo")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        # Delta jars resolve from Maven Central; Google's mirror is the fallback (CI 2026-12-05: Central "not found")
        .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def main(spark: SparkSession, root: Path, polls: int = 45) -> dict:
    """Run the pipeline under `root`; returns the table counts and the DQ results."""
    p = Paths(
        bronze=str(root / "bronze/station_status_events"),
        silver=str(root / "silver/station_availability"),
        deadletter=str(root / "silver/station_availability_deadletter"),
        gold=str(root / "gold/fact_availability_15min"),
        silver_checkpoint=str(root / "checkpoints/silver"),
        gold_checkpoint=str(root / "checkpoints/gold"),
        dim_station=str(root / "gold/dim_station"),
    )
    info_path = str(root / "bronze/station_information")
    status = json.loads((FIXTURES / "station_status.json").read_text())
    info = json.loads((FIXTURES / "station_information.json").read_text())
    # Polls start just after the recording: earlier, the recorded station reports would be in the future
    start = datetime.fromtimestamp(status["last_updated"], UTC).replace(second=0) + timedelta(minutes=1)

    # Day 1 snapshot, then a day 2 snapshot with a rename and a capacity change (two new SCD2 versions)
    land_information(spark, info_path, info, start - timedelta(hours=1))
    day2 = copy.deepcopy(info)
    day2["data"]["stations"][0]["name"] += " (renamed)"
    day2["data"]["stations"][1]["capacity"] += 4
    land_information(spark, info_path, day2, start + timedelta(days=1))
    apply_snapshots(spark, info_path, p.dim_station)

    bronze_rows = simulated_polls(status, start, polls)
    data = [tuple(r[f.name] for f in BRONZE_SCHEMA.fields) for r in bronze_rows]
    spark.createDataFrame(data, BRONZE_SCHEMA).write.format("delta").mode("append").save(p.bronze)
    run(spark, p)  # availableNow: process all of Bronze, then stop
    rekey_facts(spark, p.dim_station, p.gold)

    def load(path: str) -> DataFrame:
        return spark.read.format("delta").load(path)

    bronze, silver, deadletter, gold, dim = (load(x) for x in (p.bronze, p.silver, p.deadletter, p.gold, p.dim_station))
    counts = {
        "bronze": bronze.count(),
        "silver": silver.count(),
        "deadletter": deadletter.count(),
        "gold_windows": gold.count(),
        "dim_station_versions": dim.count(),
    }
    checks = [
        *scd2_checks(dim),
        *reconciliation_checks(bronze, silver, deadletter, start + timedelta(minutes=polls)),
        deadletter_rate_check(counts["bronze"], counts["deadletter"]),
    ]
    return {"counts": counts, "checks": checks}


if __name__ == "__main__":
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    with tempfile.TemporaryDirectory(prefix="divvy_rti_demo_") as tmp:
        result = main(spark, Path(tmp))
    spark.stop()
    print("\nTables (local Delta):")
    for name, value in result["counts"].items():
        print(f"  {name:<22}{value:>6,}")
    print("\nDQ gate:")
    for check in result["checks"]:
        print(f"  {'PASS' if check.passed else 'FAIL'}  {check.name}  ({check.value})")
    failed = [c.name for c in result["checks"] if c.gate and not c.passed]
    print(f"\n{'Gate failed: ' + ', '.join(failed) if failed else 'All gating checks passed.'}")
    sys.exit(1 if failed else 0)
