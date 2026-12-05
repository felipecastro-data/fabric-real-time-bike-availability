# Fabric Real-Time Bike Availability — Streaming · CDC/SCD2 · CI/CD

[![ci](https://github.com/felipecastro-data/fabric-real-time-bike-availability/actions/workflows/ci.yml/badge.svg)](https://github.com/felipecastro-data/fabric-real-time-bike-availability/actions/workflows/ci.yml)
[![deploy](https://github.com/felipecastro-data/fabric-real-time-bike-availability/actions/workflows/deploy.yml/badge.svg)](https://github.com/felipecastro-data/fabric-real-time-bike-availability/actions/workflows/deploy.yml)
[![terraform](https://github.com/felipecastro-data/fabric-real-time-bike-availability/actions/workflows/terraform.yml/badge.svg)](https://github.com/felipecastro-data/fabric-real-time-bike-availability/actions/workflows/terraform.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> **Status:** complete. Prod ran 24/7 for 7 days (2026-11-28 → 12-05) and is paused: the schedules ended, the
> `monitor` workflow is off and the Eventstream destinations are paused. See [docs/PLAN.md](docs/PLAN.md).
> The `deploy` badge is red by design: dev and test passed, then the Gold DQ gate stopped the prod stage because the
> paused prod has stale Silver ([run](https://github.com/felipecastro-data/fabric-real-time-bike-availability/actions/runs/47537560263)).

A real-time data platform on **Microsoft Fabric** for Divvy, Chicago's bike share. **Operations** see which of the
2,079 stations are about to run empty or full, minutes ahead, and get an email when a busy station is draining.
**Analysts** get station history (renames, capacity changes, moves) that stays correct over time and joins to trips.
It is **provisioned with Terraform**, **promoted dev → test → prod by GitHub Actions** with a smoke run in every
stage, and uses **no secrets**: every automated call goes through GitHub OIDC federated with an Entra service
principal. Batch counterpart on the same domain:
[fabric-medallion-cicd-terraform](https://github.com/felipecastro-data/fabric-medallion-cicd-terraform).

| At a glance | |
|---|---|
| Environments | 3 Fabric workspaces (dev / test / prod), each with an Eventstream, an Eventhouse, 3 lakehouses, a dashboard, an Activator and a Direct Lake model |
| Data | Live GBFS feed polled every minute: **19.2M events in 7 days** (2.7M a day), 35.6 % distinct after deduplication |
| Latency | poll → Eventhouse **p50 1.2 s, p95 2.2 s**; peak 104 events/s |
| Quality | 53 unit tests (local Spark + Delta, recorded GBFS fixtures) · `make demo` runs the warm path end to end locally · daily gate on SCD2 invariants and Bronze ↔ Silver reconciliation · dead-letter rate **0.0 %** in prod |
| Delivery | every change through a pull request · CD on every merge (dev → test → **prod with approval**) · a watchdog that opens a GitHub issue when the stream stops |
| Cost | the 7-day run used about half of an F64 trial capacity (avg 50.5 %, peak 73.4 %), 0 throttling |

![Real-Time Dashboard: stations reporting, near empty, near full, map and list of near-empty stations](docs/screenshots/rtd_bike_availability_dev.jpg)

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

```mermaid
flowchart LR
    PR[Pull request] -->|ci: ruff + type hints · pytest · item validation · wheel · actionlint<br/>terraform: fmt · validate · tflint · plan| Main[main]
    Main -->|terraform apply<br/>approval: platform| TF[(Workspaces · lakehouses<br/>Eventhouse · Eventstream · shortcuts)]
    Main -->|deploy| Dev[dev<br/>push items · KQL schema · smoke run]
    Dev --> Test[test<br/>same steps]
    Test -->|approval: prod| Prod[prod<br/>same steps + schedules]
    Prod -.->|monitor every 30 min| Issue[GitHub issue<br/>when polls or the stream stop]
```

- **Hot path (seconds):** the poller sends one event per station to an Eventstream custom endpoint with Entra auth.
  A KQL update policy adds the fill rate and flags; materialized views keep one row per state and the latest state
  per station. The dashboard and Activator read KQL functions.
- **Warm path (minutes):** the Eventstream also lands Bronze Delta. An hourly Spark Structured Streaming job (watermark,
  checkpoint, idempotent `foreachBatch` MERGE) validates into Silver, sends bad rows to a dead-letter table with
  reason codes, and builds 15-minute Gold windows per station.
- **CDC / SCD2:** a daily `station_information` snapshot is hash-diffed against `dim_station` and applied in one Delta
  MERGE, dated by the feed's `last_updated` rather than load time, so replays give the same history.
- **Serving:** Real-Time Dashboard, Activator email when a busy station drops below 10 % bikes, and a Direct Lake
  model joining availability to medallion trips through the `short_name` station key.

## What makes it production-grade

- **Infrastructure as code:** workspaces, roles, lakehouses, the Eventhouse, the KQL database, the Eventstream shell,
  shortcuts and Spark settings are Terraform (`microsoft/fabric`), with HCP Terraform state, a plan on every PR and an
  approval-gated apply.
- **One definition, every stage:** item definitions live in Git and are deployed by REST as the service principal,
  with stage IDs filled in at deploy time ([ADR 0006](docs/adr/0006-ownership-terraform-vs-rest-deploy.md)). Each
  stage smoke-runs the poller, the stream and the SCD2 + data-quality gate before the next stage starts.
- **Tested logic, thin notebooks:** GBFS client, stream loop, Silver validation, SCD2 and data-quality rules live in
  the `divvy_rti` package (`src/`), tested with local Spark + Delta on recorded feed fixtures, and shipped as a wheel.
- **Idempotent everywhere:** streaming checkpoints and per-batch MERGEs, SCD2 reruns are no-ops, and the daily
  snapshot replaces only its own day (the run fails if any other day's row count changes).
- **Nothing silently dropped:** Silver rejects go to a dead-letter table with a reason code and a hash of the Bronze
  row, and every day the gate checks Bronze = Silver + dead-letter.
- **Data-quality gate:** unique version keys, one current version per station, contiguous intervals, open end ⇔
  current, reconciliation in both directions, dead-letter rate ≤ 1 %, Silver freshness. Results land in `dq_results`;
  a failed gate fails the run.
- **Lineage and audit:** every event carries `poll_id`, poll time and feed time; every notebook writes a JSON run
  record with inputs, counts, timings and the traceback on failure.
- **Operability:** a `monitor` workflow checks every 30 minutes that polls keep landing and the hourly stream runs,
  and opens one GitHub issue when they don't.

## What the gates caught

| Found by | Problem | Fix |
|---|---|---|
| Watchdog during the 7-day run ([#20](https://github.com/felipecastro-data/fabric-real-time-bike-availability/issues/20)) | After 3 days, uncompacted Gold tables slowed every MERGE; hourly runs overlapped on one checkpoint and Direct Lake refused to frame the fact table | Bounded stream stop, `OPTIMIZE` Silver/Gold every run, prod deploys skip the Silver smoke run while it's scheduled (#21–#23). 84 / 84 runs green after the fix |
| Day-2 snapshot check in dev | Fabric's older delta-rs ignored the overwrite predicate and replaced the whole snapshot table | Delete-day + append, guarded by other days' row counts; reproduced locally on both versions |
| Terraform apply | The provider's job scheduler rejects Notebook items, though the REST API accepts them | Schedules in `infra/prod_schedules.json`, upserted by the deploy as the service principal |
| Deploy to a fresh test workspace | The KQL external table over `dim_station` couldn't infer a schema before the Delta table existed | Explicit schema, with a unit test that keeps it equal to the code |
| Smoke test against the Eventstream | Batches over 64 KB timed out with nothing landing | The poller sends batches of at most 64 KB |

## Results: 7 days in prod, 24/7 (2026-11-28 → 12-05)

![Near-empty and near-full stations per hour over the 7-day run](docs/charts/near_empty_week.png)

Near-empty stations outnumber near-full ones about 3 to 1 all week, with a peak every day: that's where bikes need
rebalancing.

![Events per day: 2.7M pushed, about 1M distinct states](docs/charts/events_per_day.png)

The poller resends every station on each changed feed and lets the Eventhouse deduplicate
([ADR 0003](docs/adr/0003-push-full-snapshots-dedupe-downstream.md)): about two thirds of the events are unchanged
resends.

| Measure | Result |
|---|---|
| Polls | 9,198 in 169 hours, a poll in every hour; longest gap 7.5 min (the hourly poller restart) |
| Latency | poll → Eventhouse p50 1.2 s / p95 2.2 s; feed publish → poll p50 51 s / p95 91 s |
| Runs | poller 169 / 169; Silver/Gold stream 154 / 167, every failure in the incident above |
| Data quality | dead-letter 0.0 %; every daily SCD2 + reconciliation gate passed |
| Station history | 25 SCD2 versions opened: 6 new stations, 14 capacity changes, 4 renames, 1 key change |
| Capacity | 19.1M CU-seconds in prod; the Gold lakehouse and the Silver/Gold stream are 78 % of it |

Per-item capacity use, retention and what changes at 10× are in
[docs/design.md](docs/design.md#5-7-day-prod-run-2026-11-28--12-05). Charts are drawn from prod KQL by
[`docs/charts/run_charts.py`](docs/charts/run_charts.py).

## Architecture decisions

| ADR | Decision | Rejected alternatives |
|---|---|---|
| [0001](docs/adr/0001-poller-in-a-fabric-python-notebook.md) | Poller in a Fabric Python notebook | Azure Function, Eventstream HTTP source |
| [0002](docs/adr/0002-dual-sink-eventhouse-and-delta.md) | One Eventstream, two sinks: Eventhouse (hot) and Delta (warm) | Eventhouse only, Delta only |
| [0003](docs/adr/0003-push-full-snapshots-dedupe-downstream.md) | Push every station on every poll, deduplicate downstream | Push only changed stations |
| [0004](docs/adr/0004-scd2-dated-by-feed-time-via-hash-diff.md) | SCD2 by hash-diff, dated by feed time | Load-time dating, column-by-column compare |
| [0005](docs/adr/0005-activator-on-a-kql-query.md) | Activator on a KQL query | Activator rule on the event stream |
| [0006](docs/adr/0006-ownership-terraform-vs-rest-deploy.md) | Terraform for containers, REST deploy for definitions and schedules | Terraform for everything, Git sync + deployment pipeline |
| [0007](docs/adr/0007-station-key-bridge-short-name.md) | Join trips through GBFS `short_name` | Station name, nearest lat/lon, medallion `dim_station` shortcut |

Scalability, cost, governance and security are covered in [docs/design.md](docs/design.md).

## Screenshots

![Deploy workflow: dev, test and prod green, prod approved](docs/screenshots/cd_dev_test_prod.png)

![The watchdog's GitHub issue during the 7-day run, with root cause and fixes](docs/screenshots/monitor_issue_incident.png)

## Tech stack

| Area | Tools |
|---|---|
| Real-Time Intelligence | Eventstream (custom endpoint), Eventhouse / KQL (update policies, materialized views, functions), Real-Time Dashboard, Activator |
| Processing | Python notebooks, PySpark 3.5 Structured Streaming, Delta Lake (Fabric Runtime 1.3), Direct Lake |
| Infrastructure as code | Terraform `microsoft/fabric`, HCP Terraform remote state, tflint |
| CI/CD | GitHub Actions, OIDC → Entra service principal (no secrets), environments with required reviewers, actionlint |
| Testing & quality | pytest, chispa, local Spark + Delta, recorded GBFS fixtures, data-quality gate |

## Repository layout

```
.github/workflows/  ci · terraform (plan/apply) · deploy (dev → test → prod) · monitor (prod watchdog) · fabric-run
infra/              Terraform stack + prod schedules
fabric/             notebooks, Eventstream, dashboard, Activator, semantic model (Git definitions)
kql/schema.kql      tables, update policy, materialized views, functions, retention
src/divvy_rti/      GBFS client, stream loop, Silver validation, SCD2, data-quality rules (packaged as a wheel)
tests/unit/         pytest, local Spark + Delta, recorded GBFS fixtures
demo/               make demo: the warm path end to end on local Spark + Delta
tools/              deploy script, Fabric REST helpers, item validator
docs/               PLAN, design, ADRs, screenshots, charts
Makefile            make check (what CI runs), make demo
.devcontainer/      Java 17 + uv (Python 3.11), for Codespaces or VS Code
```

## Run it yourself

### Locally: the pipeline in one command

```bash
make demo
```

Runs the warm path end to end in about a minute, with no Fabric or cloud account: it replays the recorded Divvy feed
as 45 one-minute polls into a local Bronze Delta table, then runs the same package code as the Fabric notebooks
(Silver + dead-letter, Gold 15-minute windows, the SCD2 `dim_station` from two daily snapshots) and the DQ gate:

```text
Tables (local Delta):
  bronze                   902
  silver                   196
  deadletter                 1
  gold_windows              60
  dim_station_versions      22
...
All gating checks passed.
```

```bash
make check
```

Runs `uv sync --locked`, ruff (lint, format, type hints), the unit tests on local Spark + Delta, Fabric item validation and the wheel build.
Needs [uv](https://docs.astral.sh/uv/) and **Java 17** (on macOS: `brew install uv openjdk@17`), or open the repo in
a **Codespace / devcontainer**.

### In Fabric

You need a Fabric capacity (a trial works), an Entra app registration with GitHub OIDC federated credentials, and an
HCP Terraform organization. Then:

1. Set the repository variables (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `FABRIC_CAPACITY_ID`, `FABRIC_SP_OBJECT_ID`,
   `FABRIC_ADMIN_USER_OBJECT_ID`) and the secrets `TF_API_TOKEN` and `ALERT_EMAIL`, and create the `platform`, `dev`,
   `test` and `prod` GitHub environments.
2. Run the `terraform` workflow to create the three workspaces and their containers, then set the
   `FABRIC_WORKSPACE_ID_*` variables from its `workspace_ids` output.
3. Set the streaming window in `infra/prod_schedules.json` and run the `deploy` workflow: each stage pushes the items,
   applies `kql/schema.kql`, smoke-runs the notebooks, refreshes the model and creates the Activator.
4. Set the repository variable `MONITOR_PROD=true` and enable the `monitor` workflow (`gh workflow enable monitor`) for
   the length of the prod run; disable both afterwards.

## 🏅 Author & Certifications

**Felipe Castro**
Senior Data Engineer @ EPAM Systems

- 🏅 **[DP-700: Microsoft Certified: Fabric Data Engineer Associate](https://learn.microsoft.com/api/credentials/share/en-us/FelipeCastro-8026/96572499DF943EBC?sharingId=13D660F56C1DFFA3)**
- 🏅 **[DP-600: Microsoft Certified: Fabric Analytics Engineer Associate](https://learn.microsoft.com/api/credentials/share/en-us/FelipeCastro-8026/6C5A2F5A8A5864FC?sharingId=13D660F56C1DFFA3)**
- 🏅 **[PL-300: Microsoft Certified: Power BI Data Analyst Associate](https://learn.microsoft.com/api/credentials/share/en-us/FelipeCastro-8026/F853AABE365874B3?sharingId=13D660F56C1DFFA3)**

---

## 🚀 Tools & Tech

![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-000000?style=flat&logo=Microsoft&logoColor=white)
![KQL](https://img.shields.io/badge/KQL%20%2F%20Eventhouse-0078D4?style=flat&logo=microsoft&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-844FBA?style=flat&logo=terraform&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-2088FF?style=flat&logo=githubactions&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E34F26?style=flat&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=flat&logo=databricks&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-0A9EDC?style=flat&logo=pytest&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=flat&logo=powerbi&logoColor=black)

---

## License

[MIT](LICENSE)
