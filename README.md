# Fabric Real-Time Bike Availability

Streaming + CDC/SCD2 platform on Microsoft Fabric for Divvy, Chicago's bike share: operations see which of the 2,079
stations are about to run empty or full, minutes ahead, and analysts get station history (renames, capacity changes,
moves) that stays correct over time. Batch counterpart on the same domain:
[fabric-medallion-cicd-terraform](https://github.com/felipecastro-data/fabric-medallion-cicd-terraform).

![Real-Time Dashboard: stations reporting, near empty, near full, map and list of near-empty stations](docs/screenshots/rtd_bike_availability_dev.jpg)

## Results: 7 days in prod, 24/7 (2026-11-28 → 12-05)

| | |
|---|---|
| Events | **19.2M** pushed (2.7M a day), 35.6 % distinct after deduplication |
| Latency | poll → Eventhouse **p50 1.2 s, p95 2.2 s**; feed publish → poll p50 51 s |
| Ingest | 34.9 events/s average, 104 at the peak minute; a poll landed in every hour of the week |
| Reliability | poller 169 / 169 runs; Silver/Gold stream 154 / 167, with every failure in one incident, found and fixed mid-run ([#20](https://github.com/felipecastro-data/fabric-real-time-bike-availability/issues/20)) |
| Data quality | dead-letter rate **0.0 %**; every daily SCD2 + reconciliation gate passed |
| Station history | 25 SCD2 versions opened: 6 new stations, 14 capacity changes, 4 renames, 1 key change |
| Cost | about half of an F64 trial capacity for the week (avg 50.5 %, peak 73.4 %), 0 throttling |

![Near-empty and near-full stations per hour over the 7-day run](docs/charts/near_empty_week.png)

![Events per day: 2.7M pushed, about 1M distinct states](docs/charts/events_per_day.png)

The poller resends every station on each changed feed and lets the Eventhouse deduplicate
([ADR 0003](docs/adr/0003-push-full-snapshots-dedupe-downstream.md)): about two thirds of the events are unchanged
resends. Full figures, per-item capacity use and the incident: [docs/design.md](docs/design.md#5-7-day-prod-run-2026-11-28--12-05).
Charts: `uv run --no-project --with matplotlib python docs/charts/run_charts.py <prod-workspace-id>`.

## Architecture

```mermaid
flowchart LR
    GBFS[Divvy GBFS v2.3<br/>station_status 60 s<br/>station_information daily]
    P[nb_gbfs_poller<br/>Python notebook]
    ES{{es_station_status<br/>Eventstream}}
    EH[(eh_bikes Eventhouse<br/>update policy · dedup MV · latest MV)]
    B[(lh_bronze)]
    S[(lh_silver<br/>+ dead-letter)]
    G[(lh_gold<br/>fact_availability_15min<br/>dim_station SCD2)]
    D[Real-Time Dashboard]
    A[Activator<br/>email alerts]
    SM[Direct Lake model]
    MG[(medallion fact_trips)]
    GBFS --> P --> ES
    ES -->|hot path, seconds| EH --> D
    EH --> A
    ES -->|warm path, minutes| B -->|Structured Streaming| S --> G --> SM
    GBFS -->|daily snapshot · hash-diff CDC| B
    MG -. OneLake shortcut .-> G
```

- **Hot path (seconds):** the poller sends one event per station to an Eventstream custom endpoint with Entra auth (no
  keys). A KQL update policy adds the fill rate and flags; materialized views keep one row per state and the latest
  state per station. The dashboard and Activator read KQL functions.
- **Warm path (minutes):** the Eventstream also lands Bronze Delta. An hourly Spark Structured Streaming job validates
  into Silver (bad rows to a dead-letter table with reason codes) and builds 15-minute Gold windows per station.
- **CDC / SCD2:** a daily `station_information` snapshot is hash-diffed against `dim_station` and applied in one Delta
  MERGE, dated by the feed's `last_updated` rather than load time. A data-quality gate checks the SCD2 invariants and
  reconciles Bronze with Silver every day.
- **Serving:** Real-Time Dashboard, Activator email when a busy station drops below 10 % bikes, and a Direct Lake
  model joining availability to medallion trips through the `short_name` station key.

## How it's built and shipped

| Concern | Choice |
|---|---|
| Infrastructure | Terraform (HCP state): 3 workspaces (dev, test, prod), lakehouses, Eventhouse, KQL database, Eventstream, shortcuts |
| Items | Git definitions deployed by REST as a service principal, same files in every stage ([ADR 0006](docs/adr/0006-ownership-terraform-vs-rest-deploy.md)) |
| CI | `ci`: ruff, pytest on local Spark + Delta, Fabric item validator, wheel build, actionlint |
| CD | `deploy`: dev → test → prod over GitHub OIDC (no secrets), each stage pushes items, applies the KQL schema, smoke-runs the notebooks and the DQ gate, refreshes the model; prod needs approval |
| Operations | prod schedules from `infra/prod_schedules.json`; `monitor` workflow opens a GitHub issue when polls or the hourly stream stop |

## Repository layout

```
src/divvy_rti/      GBFS client, stream loop, Silver validation, SCD2, data-quality rules (packaged as a wheel)
fabric/             notebooks, Eventstream, dashboard, Activator, semantic model (Git definitions)
kql/schema.kql      tables, update policy, materialized views, functions, retention
infra/              Terraform stack + prod schedules
tools/              deploy, Fabric REST helpers, item validator
tests/unit/         pytest, local Spark + Delta, recorded GBFS fixtures
docs/               PLAN, design (scalability, cost, governance, security), ADRs, screenshots, charts
```

## Run the checks locally

Needs [uv](https://docs.astral.sh/uv/) and Java 17 (or open the devcontainer):

```bash
make check
```

## Documentation

- [docs/design.md](docs/design.md): scalability, cost, governance, security, and the 7-day run's results.
- [docs/adr/](docs/adr/): 7 decisions, from running the poller in a notebook to the station key bridge.
- [docs/PLAN.md](docs/PLAN.md): dated plan and progress log.

## Status

The 7-day prod run is complete and prod is paused: the schedules ended, the monitor is off and the Eventstream
destinations are paused. The Eventhouse keeps 30 days of data. Everything ran on a Fabric trial capacity, and the stack
can be re-created from Terraform and the `deploy` workflow on a new capacity.

## License

[MIT](LICENSE)
