# Design: scalability, cost, governance and security

This document covers how the streaming platform behaves, what it costs, who owns and can reach what, and what changes
as it grows. The reasoning behind the main choices is in the [architecture decision records](adr/).

Figures are from dev, test and the first prod deploy (2026-11-12 → 11-13) unless stated otherwise. Prod figures are
from the 7-day 24/7 run, 2026-11-28 00:00 → 12-05 00:00 UTC ([section 5](#5-7-day-prod-run-2026-11-28--12-05)).

## 1. Scalability

### Volumes

| Stream / table | Volume | Notes |
|---|---:|---|
| GBFS `station_status` | 2,079 stations, 763 KB per feed, `ttl` 60 s | 1,178 classic + 901 lightweight |
| Events pushed (every station per changed feed) | ≈ 2.7M / day (upper bound 3.0M); prod **2.71–2.84M / day** | [ADR 0003](adr/0003-push-full-snapshots-dedupe-downstream.md); hourly restart gaps excluded |
| Distinct states `(station_id, last_reported)` | 57 % of events in dev (3,569 / 6,237) | Prod: **35.6 %** (6.83M / 19.17M over 7 days) |
| Peak ingest | 69 events/s in a minute (dev); prod avg 34.9, peak **104** events/s | One poll = 2,079 events sent in batches ≤ 64 KB |
| `dim_station` | 2,079 rows + one per real change | Grows by rename, capacity change, relocation > 100 m or removal |
| `fact_availability_15min` | 2,079 rows per 15-minute window ≈ 200k / day | One row per station and window, from every valid poll |

### Compute per environment

| Environment | Starter pool max nodes | Session timeout | Runs |
|---|---:|---:|---|
| dev | 2 | 20 min | On demand: bounded poller runs, Silver/Gold `availableNow` |
| test | 2 | 20 min | The deploy smoke run only |
| prod | 4 | 30 min | Smoke run on each deploy; 24/7 schedules 2026-11-28 → 12-05 |

Prod schedules (`infra/prod_schedules.json`):

- poller hourly, about 55 minutes of polling per run;
- Silver/Gold stream hourly, about 50 minutes with a 1-minute trigger, stopping between batches so two runs never
  share a checkpoint;
- station snapshot daily at 06:00 Chicago;
- SCD2 + data-quality gate daily at 06:30 Chicago.

### Measured runtimes (prod smoke run as the service principal, 2026-11-13)

| Step | Time |
|---|---:|
| `nb_bronze_station_information` (snapshot) | 40 s |
| `nb_gbfs_poller`, 3 minutes of polling | 182 s |
| `nb_silver_availability`, `availableNow` | 162 s |
| `nb_gold_dim_station` (SCD2 + data-quality gate + re-key) | 142 s |
| Whole stage deploy (push, smoke run, model refresh, Activator) | about 14 min |

Latency per hop, from KQL `latency_by_hop()` in dev:

- poll → ingest: p50 1.1–1.4 s, p95 2–20 s;
- feed → poll: p50 about 48 s.

Prod, 19.2M events over 7 days:

| Hop | p50 | p95 |
|---|---:|---:|
| station report → feed publish (stations reporting, 56 % of events) | 62 s | 158 s |
| feed publish → poll | 51 s | 91 s |
| poll → Eventhouse ingestion | 1.2 s | 2.2 s |

44 % of events come from stations whose last report is stale (`is_stale`), which is why the hop is measured on
reporting stations only.

### What changes at 10× (about 20k stations or a 6-second feed)

| Pressure | Change |
|---|---|
| One poller can't send 20k events per poll in time | Shard the poller by `region_id` (one schedule per shard). Downstream is unchanged because the keys are per station. |
| Bronze flush (≤ 120 s) and Silver micro-batches grow | Prod pool to larger nodes. Partition Bronze by `polled_date`. `OPTIMIZE` daily. |
| KQL ingestion and materialized views | Eventhouse scales by itself. Shorten hot cache and keep 30-day retention. |
| Event volume costs more than it's worth | Switch to changes-only push with the poller's state in a lakehouse file ([ADR 0003](adr/0003-push-full-snapshots-dedupe-downstream.md)'s rejected option) |

## 2. Cost

### Capacity

Everything runs on a Fabric **trial capacity (FTL64)**, which ends about 2026-12-11. There is no Azure subscription,
so the platform uses no Azure Function, Key Vault or Event Hubs namespace of its own.

### What uses capacity units

| Workload | When | Note |
|---|---|---|
| Poller (Python notebook) | 24/7 during the run | Small, but always on: it sleeps between polls |
| Silver/Gold stream (Spark) | 24/7 during the run | The largest Spark consumer: one session per hour |
| Eventstream + Eventhouse ingestion, materialized views | 24/7 during the run | Scales with events: one more reason to measure the deduplication ratio |
| Daily snapshot + SCD2 | 2 short runs a day | Negligible |
| Deploy smoke run | Each deploy, 3 stages | About 14 minutes per stage |
| Dashboard queries + Activator | Every 5 min (Activator), plus viewers | Small |

Measured CU use, from the Fabric Capacity Metrics app (14-day items table read on 2026-12-05, so it also holds
the deploy smoke runs before the run):

| Prod item | Kind | CU (s) | Share of prod |
|---|---|---:|---:|
| `lh_gold` | Lakehouse | 7.93M | 41 % |
| `nb_silver_availability` | Spark notebook (hourly stream) | 7.03M | 37 % |
| `eh_bikes` | Eventhouse | 2.09M | 11 % |
| `es_station_status` | Eventstream | 1.12M | 6 % |
| `nb_gbfs_poller` | Python notebook | 0.55M | 3 % |
| `lh_silver`, `lh_bronze` | Lakehouse | 0.33M | 2 % |
| `nb_gold_dim_station`, `act_bike_alerts` | Spark notebook, Activator | 0.09M | < 1 % |
| `sm_bike_availability`, `rtd_bike_availability`, 3 SQL endpoints, `nb_bronze_station_information` | Model, dashboard, SQL, Spark | 1,863 | < 0.01 % |
| **Prod total** | | **19.1M** | 86 % of the capacity's 22.3M |

- An FTL64 offers 64 CU × 604,800 s = 38.7M CU (s) a week. The prod run used about half of it: average utilization
  over the run's 7 days was **50.5 %**, peak **73.4 %**, with **0 throttling and 0 rejected operations**.
- Utilization climbed to about 70 % on 11-30 → 12-01, while the uncompacted Gold tables slowed every MERGE (#20),
  and settled near 40 % after `OPTIMIZE` was added (#23).
- The Gold lakehouse and the Silver/Gold stream are 78 % of the cost: the per-minute Gold MERGE is the main lever. A
  5-minute trigger would cut it, at the cost of fresher-than-needed 15-minute windows arriving later.
- The dev and test Eventhouses used about 1.45M CU (s) each with no ingestion: an Eventhouse consumes capacity while
  it is active, so non-prod Eventhouses should be suspended between sessions.

### Cost controls

- Only prod runs continuously, and only for 7 days. The schedules have an end date, so they stop on their own.
- dev and test never run on a schedule: they run a bounded poller and `availableNow` streams.
- After the run: the monitor is switched off and the Eventstream stopped. The Eventhouse keeps its 30 days of data,
  with no new ingestion.

## 3. Governance

### Ownership and layers

| Layer | Store | Contents | Contract |
|---|---|---|---|
| Hot | `kqldb_bikes` | `station_status_raw` → `station_status` (update policy), dedup view, latest view, functions | Schema and policies in `kql/schema.kql`, applied by CI to every stage |
| Bronze | `lh_bronze` | `station_status_events` (as sent, plus Eventstream timestamps), `station_information` daily snapshots, wheels, run records | Event envelope with `schema_version`; snapshot replaced per Chicago date only |
| Silver | `lh_silver` | `station_availability` (one row per state), `availability_deadletter` with reason codes | Validation in `divvy_rti.availability`; Bronze = Silver + dead-letter checked by the data-quality gate |
| Gold | `lh_gold` | `fact_availability_15min`, `dim_station` (SCD2), `dq_results`, shortcuts `fact_trips` / `dim_date` | SCD2 invariants and dead-letter rate ≤ 1 % gate every daily run |
| Serving | workspace items | `rtd_bike_availability`, `sm_bike_availability` (Direct Lake), `act_bike_alerts` | Git definitions deployed by CI ([ADR 0006](adr/0006-ownership-terraform-vs-rest-deploy.md)) |

### Lineage

- Every event carries `poll_id`, `polled_at` and `feed_last_updated`. Bronze adds the Eventstream enqueue and
  processing times, so any Gold window can be traced to the polls that built it.
- Dead-letter rows keep a SHA-256 of the Bronze row and a reason code.
- Every notebook writes a JSON run record (inputs, counts, timings, traceback on failure) to
  `<lakehouse>/Files/runs/<notebook>/<date>/<run_id>.json`.
- Medallion `fact_trips` is read in place through a OneLake shortcut, never copied
  ([ADR 0007](adr/0007-station-key-bridge-short-name.md)).

### Retention

| Data | Current | Policy |
|---|---|---|
| KQL tables and views | 30 days, 7 days hot cache | Enough for the dashboard and alerts. History lives in Delta. |
| Bronze / Silver / Gold Delta | Kept; default Delta history | Silver and Gold compacted (`OPTIMIZE`) at the end of every hourly run: without it Direct Lake hit its parquet-file guardrail on day 3. Add `VACUUM` if the run is extended beyond a week |
| Streaming checkpoints | `Files/checkpoints/…_v2` | Kept with the tables; deleting one means a rebuild from Bronze |
| Run records, `dq_results` | Append-only | Kept: they are the audit trail |

GBFS is a public feed with no personal data. The only personal value in the platform is the alert recipient, which is
kept out of Git (next section).

## 4. Security

### Identities

| Identity | Used by | Access |
|---|---|---|
| Entra service principal `sp-fabric-medallion-cicd` | GitHub Actions through **OIDC federation** (no client secret) | Admin on the three workspaces (it creates them through Terraform). Deploys every item, **owns the prod schedules**, so scheduled jobs run as it. |
| Human administrator | Portal work, approvals | Admin on every workspace |
| Notebooks at run time | Eventstream custom endpoint, Fabric API | `notebookutils` tokens for the identity that runs the job. No keys or connection strings anywhere. |
| Dashboard viewers | KQL external table over `lh_gold.dim_station` | `;impersonate`: the viewer's own OneLake access applies |

The federated credentials are scoped to this repository's `main` branch, pull requests and the `platform` / `dev` /
`test` / `prod` environments, using GitHub's immutable owner and repository IDs.

There are two stored secrets:

- `TF_API_TOKEN` for the HCP Terraform state;
- `ALERT_EMAIL` for the Activator recipient. The repo is public, so the definition holds `{{Env:ALERT_EMAIL}}`, which
  is filled only at deploy time.

### Who can change what

| Change | Gate |
|---|---|
| Anything on `main` | Pull request, green `ci` (ruff, pytest, item validator, wheel, actionlint), squash merge |
| Platform (Terraform apply) | GitHub environment `platform`: required reviewer |
| Prod items and schedules | GitHub environment `prod`: required reviewer, after dev and test deployed and smoke-ran green |
| Prod data | Only the scheduled notebooks and the smoke run write it. Lakehouses and the Eventhouse have `prevent_destroy`. |

### Hardening for a real tenant

- One service principal per stage with **Contributor**, and a separate platform identity for workspace creation.
- Key Vault-backed secrets once an Azure subscription exists. The alert recipient becomes a distribution list or a
  Teams channel.
- Viewers get **Viewer** on Gold and the dashboard only, never on Bronze/Silver or the KQL raw table.
- Outbound access protection: the only external call is the public GBFS HTTPS feed.

## 5. 7-day prod run (2026-11-28 → 12-05)

The four prod schedules ran from 2026-11-28 00:00 to their end date, 2026-12-05 00:00 UTC. Figures from KQL
(`station_status`), the Fabric job history and the notebooks' run records.

| Measure | Result |
|---|---|
| Polls | 9,198 in 169 hours (every hour of the window). 165 gaps over 5 min, longest 7.5 min: the hourly poller restart |
| Events | 19.17M raw, 2.71–2.84M / day; 6.83M distinct `(station_id, last_reported)` = 35.6 % |
| Ingest rate | 34.9 events/s average, 104 events/s peak minute |
| Latency | poll → ingestion p50 1.2 s / p95 2.2 s; feed → poll p50 51 s / p95 91 s |
| Poller runs | 169 / 169 scheduled runs completed |
| Silver/Gold stream runs | 154 / 167 completed. 13 failed between 2026-11-30 19:00 and 12-01 10:00 UTC: uncompacted Delta tables slowed Gold MERGEs until hourly runs overlapped ([#20](https://github.com/felipecastro-data/fabric-real-time-bike-availability/issues/20), fixed by #21–#23). 84 / 84 after the fix |
| Dead-letter rate | 0.0 % on every daily data-quality run |
| Daily snapshot | 8 snapshots kept side by side (2,084–2,085 stations each); 11-30 was missed during the incident and caught up |
| SCD2 changes caught | 25 versions opened, 19 closed: 6 new stations, 14 capacity changes, 4 renames, 1 `short_name` change. Every daily gate passed (SCD2 invariants, Bronze ↔ Silver reconcile) |
| Watchdog | 2 alerts: the 12-01 incident (issue #20) and the planned stop at the window end (issue #24) |

After the run the `monitor` workflow was switched off (`MONITOR_PROD=false`) and the Eventstream's two destinations
paused (2026-12-05). The Eventhouse keeps its 30 days of data.
