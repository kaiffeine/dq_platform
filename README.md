# Data Quality & Observability Platform

A batch ingestion pipeline that treats data quality as a first-class,
observable part of the pipeline — not an afterthought. It ingests daily
order events into a Delta Lake table, runs rule-based checks (Soda Core)
and a statistical volume-anomaly check on every run, and sends one
consolidated alert when something looks wrong.

## Problem statement

Most "toy" ingestion pipelines move data and stop there. In production,
the harder problem is knowing when the data itself is wrong: a source
system silently adds a column, an upstream retry bug creates duplicate
records, or a broken job dumps 6x the normal volume into today's batch.
By the time someone notices in a downstream dashboard, the bad data has
already propagated.

This project targets one SLA-style contract:

> **"Every batch that lands in `bronze_orders` is schema-valid, has no
> duplicate order IDs, has an acceptable null rate, and has a volume
> consistent with recent history — and if it isn't, someone is told
> within one pipeline run, not when a downstream report looks wrong."**

## Architecture

![Full asset lineage graph](screenshots/asset_lineage_graph.png)

`raw_orders` → `bronze_orders` (Delta Lake, append + schema-merge) → `quality_report` (Soda Core) and `run_history` (DuckDB) → `volume_anomaly_check` → `pipeline_alert`.

Everything is a **Dagster asset** — a named, typed thing with lineage —
rather than a loose sequence of tasks. That's a deliberate choice: asset-based
orchestration (Dagster, and increasingly Airflow 3) models "what data exists
and what depends on it," which is what you actually want to reason about
when a check fails and you need to know exactly which table is suspect.

## Why these tools

| Piece | Choice | Why |
|---|---|---|
| Orchestration | Dagster | Asset-based lineage, typed I/O, built-in metadata/observability UI |
| Storage | Delta Lake (`deltalake`/delta-rs) | ACID writes, schema evolution, ready to swap for Iceberg later — same append/merge story |
| Rule checks | Soda Core (DuckDB backend) | Declarative SodaCL checks (schema, nulls, uniqueness, validity) without standing up a warehouse |
| Anomaly check | Hand-rolled (trailing average + threshold) | Kept simple and transparent on purpose — the point is to show the *mechanism*, not hide it behind a library |
| Alerting | Slack webhook (optional) | One consolidated message per run, not one per failed check — avoids alert fatigue |

## Key design decisions (the part worth discussing in an interview)

1. **Schema drift is merged, not rejected.**
   `write_deltalake(..., schema_mode="merge")` lets new columns (like
   `payment_method`, introduced mid-stream by the simulated source) land
   without breaking the pipeline. Rejecting on drift is "safer" in theory
   but breaks the pipeline every time a source team ships a change — the
   pragmatic default is to accept and **surface** drift via the schema
   check, not silently swallow it or hard-fail on it.

2. **Quality checks run against the full table state, not just today's
   batch.** `quality_report` reads the entire `bronze_orders` Delta table
   before scanning. This was actually proven out during testing: duplicate
   `order_id`s injected on one day's batch kept failing the uniqueness
   check on every subsequent run until addressed — which is the correct
   behavior for a uniqueness constraint, but worth being explicit about,
   since it's a different tradeoff than only checking the incremental
   batch (cheaper, but would miss constraint violations spanning batches).

3. **Anomaly detection is separate from rule-based checks.** Soda's SodaCL
   is good at row/schema-level rules; "is today's volume way outside the
   norm" is a time-series question needing a lookback window. Keeping
   these as two distinct assets keeps the reasoning honest: one is a
   deterministic rule, the other is a statistical judgment call with a
   tunable threshold (`DEVIATION_THRESHOLD` in `anomaly_checks.py`).

4. **One alert per run, not one per failed check.** `pipeline_alert`
   consumes both the quality report and the anomaly result and sends a
   single consolidated message. Alert fatigue is a real operational
   problem — five separate Slack messages for one bad batch trains
   people to ignore the channel.

## What breaks at scale (and how I'd address it)

- **Full-table quality scans get expensive.** Re-reading and scanning the
  entire `bronze_orders` table on every run is fine at demo scale; at real
  volume, you'd (a) partition checks by batch/date and only re-validate
  affected partitions, or (b) use Soda's incremental/sampling checks, or
  (c) push uniqueness enforcement into the write layer (Delta's `MERGE`
  with a dedup key) rather than checking it after the fact.
- **The anomaly threshold is a flat percentage.** A real system would use
  the trailing window's variance (a proper z-score or seasonal baseline)
  instead of a fixed 50% deviation — a flat threshold either misses real
  anomalies on high-variance data or false-alarms on naturally spiky data
  (e.g., weekday vs. weekend order volume).
- **Single-node DuckDB won't hold at real data volumes.** DuckDB is
  perfect for a demo/dev loop; at production scale you'd point Soda Core
  at Snowflake/BigQuery/Spark instead — the SodaCL checks themselves don't
  change, only the data source config does, which is exactly why keeping
  checks declarative (YAML) rather than hand-written SQL pays off.

## Simulated failure scenario (proof it actually catches things)

The synthetic data generator (`dq_pipeline/data_gen.py`) deliberately
injects, across a 6-day sequence of batches:

- Day 3+: ~3% null `amount` values (simulated upstream bug)
- Day 4: duplicate `order_id`s (simulated retry/double-write bug)
- Day 5: a new `payment_method` column (schema drift) **and** a 6x volume
  spike (simulated bad backfill)

Running the pipeline across these days and landing on day 5 produces:

```
WARNING quality_report: 1 quality check(s) FAILED:
  ['order_id must be unique (catches retry/double-write bugs)']
WARNING volume_anomaly_check: Volume anomaly: 3000 rows vs trailing avg 502
  (497.6% deviation, threshold 50%)
WARNING pipeline_alert: [NO WEBHOOK CONFIGURED] Would have sent:
  - 1 data quality check(s) failed: order_id must be unique...
  - Volume anomaly detected: 3000 rows vs trailing avg 502 (497.6% deviation)
```

![Quality report detail showing 5 passed / 1 failed check, with a checks_failed trend plot](screenshots/quality_report_failure_detail.png)

The Dagster UI (`dagster dev`) surfaces the same result visually: 5 of 6
Soda checks passed, the `order_id` uniqueness check failed, and the
`checks_failed` metadata plot shows the regression trending from 0 to 1
across runs — exactly the kind of observability signal a platform team
would watch in production.

The schema drift itself does **not** fail the pipeline (by design — see
decision #1 above), but is visible in the Dagster asset metadata for
`bronze_orders` and would show up in the schema check if a *required*
column were missing instead of a new optional one appearing.

## Running it

Tested end-to-end on Windows/PowerShell — commands below reflect what
actually works there (PowerShell doesn't handle the `--select '*'`
wildcard the way bash does; it gets glob-expanded to your directory's
file list instead of being passed through literally, so assets are
selected explicitly by name instead).

```powershell
pip install -r requirements.txt

# Create the Dagster metadata directory before first run — Dagster will
# error out ("not a directory or does not exist") if DAGSTER_HOME points
# to a path that isn't there yet.
New-Item -ItemType Directory -Force -Path .dagster_home
$env:DAGSTER_HOME = "$PWD\.dagster_home"

# Materialize a single batch (defaults to 2026-01-06, a clean day)
dagster asset materialize -f dq_pipeline/definitions.py --select "raw_orders,bronze_orders,quality_report,run_history,volume_anomaly_check,pipeline_alert"
```

**Reproduce the failure scenario** — build up 4 days of clean baseline
history, then land the day-5 batch that has the volume spike + duplicates:

```powershell
Remove-Item -Recurse -Force dq_pipeline\data_lake, .dagster_home -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force -Path .dagster_home | Out-Null
$env:DAGSTER_HOME = "$PWD\.dagster_home"

foreach ($d in "2026-01-01","2026-01-02","2026-01-03","2026-01-04") {
    $env:DQ_BATCH_DATE = $d
    dagster asset materialize -f dq_pipeline/definitions.py --select "raw_orders,bronze_orders,quality_report,run_history,volume_anomaly_check,pipeline_alert"
}

$env:DQ_BATCH_DATE = "2026-01-05"
dagster asset materialize -f dq_pipeline/definitions.py --select "raw_orders,bronze_orders,quality_report,run_history,volume_anomaly_check,pipeline_alert"
```

Watch for the `WARNING` lines on that last command — that's the duplicate-ID
check and volume-anomaly check both firing, consolidated into one alert.

```powershell
# Optional: wire up real Slack alerts
$env:SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/..."

# Browse the asset graph, metadata, and run history in the Dagster UI
dagster dev -f dq_pipeline/definitions.py
# then open http://127.0.0.1:3000
```

If you're on macOS/Linux/bash instead, the equivalent commands use
`export`/`$(pwd)` and the `--select '*'` wildcard works as expected there
without the quoting issues above.

## Project structure

```
dq_platform/
├── README.md
├── requirements.txt
├── screenshots/
│   ├── asset_lineage_graph.png
│   └── quality_report_failure_detail.png
├── soda_checks/
│   └── bronze_orders_checks.yml   # declarative SodaCL rules
└── dq_pipeline/
    ├── data_gen.py                # synthetic source data w/ injected issues
    ├── assets.py                  # raw_orders, bronze_orders (Delta), run_history
    ├── quality_checks.py          # quality_report (Soda Core scan)
    ├── anomaly_checks.py          # volume_anomaly_check (statistical)
    ├── alerts.py                  # pipeline_alert (Slack/log)
    └── definitions.py             # wires everything into a Dagster Definitions object
```
