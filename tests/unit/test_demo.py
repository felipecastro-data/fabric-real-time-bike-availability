import sys
from pathlib import Path

import pytest

pytest.importorskip("delta")
sys.path.insert(0, str(Path(__file__).parents[2] / "demo"))

from run_local import main  # noqa: E402


def test_demo_runs_end_to_end_and_passes_the_gate(spark, tmp_path):
    result = main(spark, tmp_path, polls=20)
    counts = result["counts"]
    assert counts["bronze"] == 20 * 20 + 2  # 20 stations x 20 polls + the corrupt row sent twice
    assert counts["deadletter"] == 1  # replayed corrupt row lands once
    assert 0 < counts["silver"] < 20 * 20  # idle stations deduplicated
    assert counts["gold_windows"] > 0
    assert counts["dim_station_versions"] == 20 + 2  # rename + capacity change open two versions
    assert all(c.passed for c in result["checks"])
