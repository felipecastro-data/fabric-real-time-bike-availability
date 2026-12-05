"""Charts of the 7-day prod run (2026-11-28 → 12-05) for the README, from prod KQL.

    uv run --no-project --with matplotlib python docs/charts/run_charts.py <prod-workspace-id>

Writes docs/charts/near_empty_week.png and docs/charts/events_per_day.png. Needs the run's data in kqldb_bikes
(30-day retention). Lives outside tools/ so that changing it doesn't trigger a deploy.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from fabric_ops import kusto_mgmt, resolve_placeholder  # noqa: E402

START, END = "2026-11-28", "2026-12-05"
OUT = Path(__file__).resolve().parent
BLUE, ORANGE = "#257de0", "#f47230"  # validated categorical slots 1-2 (dataviz palette)
DISTINCT = "count_distinct(strcat(station_id, '|', tostring(last_reported)))"  # distinct states
INK, INK_2, GRID = "#1f1f1f", "#6b6b6b", "#e7e7e7"


def query(uri: str, kql: str) -> list[dict]:
    return kusto_mgmt(uri, "kqldb_bikes", kql, endpoint="query")


def style(ax: plt.Axes, title: str, subtitle: str) -> None:
    ax.set_title(title, loc="left", fontsize=13, color=INK, pad=22, fontweight="bold")
    ax.text(0, 1.02, subtitle, transform=ax.transAxes, fontsize=9.5, color=INK_2)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=INK_2, labelsize=9, length=0)


def near_empty_week(uri: str) -> None:
    rows = query(
        uri,
        f"near_empty_trend(datetime({START}), datetime({END}))"
        " | summarize near_empty = avg(near_empty), near_full = avg(near_full) by hour = bin(polled_at, 1h)"
        " | order by hour asc",
    )
    hours = [datetime.fromisoformat(r["hour"].replace("Z", "+00:00")) for r in rows]
    fig, ax = plt.subplots(figsize=(10, 4), dpi=150)
    for key, color, label in (
        ("near_empty", ORANGE, "Near empty (< 10 % bikes)"),
        ("near_full", BLUE, "Near full (> 90 %)"),
    ):
        values = [r[key] for r in rows]
        ax.plot(hours, values, color=color, linewidth=2, label=label)
        ax.annotate(
            label,
            (hours[-1], values[-1]),
            xytext=(6, 0),
            textcoords="offset points",
            color=INK,
            fontsize=9,
            va="center",
        )
    style(
        ax,
        "Stations near empty vs near full, 7-day prod run",
        "In-service, reporting stations; hourly average of 5-minute counts (UTC). Source: kqldb_bikes",
    )
    ax.xaxis.set_major_locator(mdates.DayLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%a %d %b"))
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper left", frameon=False, fontsize=9, ncols=2, bbox_to_anchor=(0, 1.0))
    fig.tight_layout()
    fig.savefig(OUT / "near_empty_week.png")


def events_per_day(uri: str) -> None:
    rows = query(
        uri,
        f"station_status | where polled_at between (datetime({START}) .. datetime({END}))"
        f" | summarize raw = count(), distinct_states = {DISTINCT}"
        " by day = startofday(polled_at) | order by day asc",
    )
    days = [r["day"][5:10] for r in rows]
    distinct = [r["distinct_states"] / 1e6 for r in rows]
    repeats = [(r["raw"] - r["distinct_states"]) / 1e6 for r in rows]
    fig, ax = plt.subplots(figsize=(10, 4), dpi=150)
    ax.bar(days, distinct, color=BLUE, width=0.6, label="Distinct states (kept)", edgecolor="white", linewidth=2)
    ax.bar(
        days,
        repeats,
        bottom=distinct,
        color=ORANGE,
        width=0.6,
        label="Unchanged resends (deduplicated)",
        edgecolor="white",
        linewidth=2,
    )
    # whole-run totals: a state seen on both sides of midnight is one state, so per-day counts don't add up
    totals = query(
        uri,
        f"station_status | where polled_at between (datetime({START}) .. datetime({END}))"
        f" | summarize raw = count(), distinct_states = {DISTINCT}",
    )[0]
    total, kept = totals["raw"], totals["distinct_states"]
    style(
        ax,
        "Events per day: pushed vs distinct, 7-day prod run",
        f"Millions of events. {total / 1e6:.1f}M pushed, {kept / 1e6:.1f}M distinct ({kept / total:.1%}). "
        "Source: kqldb_bikes",
    )
    for i, d in enumerate(distinct):
        ax.text(i, d / 2, f"{d:.2f}M", ha="center", va="center", color="white", fontsize=8.5)
    ax.legend(loc="upper left", frameon=False, fontsize=9, ncols=2, bbox_to_anchor=(0, 1.0))
    ax.set_ylim(0, max(d + r for d, r in zip(distinct, repeats, strict=True)) * 1.18)
    fig.tight_layout()
    fig.savefig(OUT / "events_per_day.png")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    kql_uri = resolve_placeholder(sys.argv[1], "KQLDatabaseUri", "kqldb_bikes")
    near_empty_week(kql_uri)
    events_per_day(kql_uri)
