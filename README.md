# ComplaintRadar

An early-warning system for US consumer-finance complaints. It ingests the [CFPB Consumer Complaint Database](https://www.consumerfinance.gov/data-research/consumer-complaints/) every day. It flags **company + product pairs** whose complaint volume is abnormally high or whose responses are abnormally slow, and says why in plain English.

Intended users: consumer groups, journalists, and bank risk/compliance teams.

> **Complaint counts are not adjusted for company size. An alert is a prompt to investigate, not proof of wrongdoing.**

**Stack:** Python 3.11+, Apache Airflow 3.4 (Docker Compose), BigQuery, FastAPI, Power BI, pytest, GitHub Actions. LangChain is used only for the weekly summary.

---

## The problem

The CFPB publishes about 20M complaints, and the count is growing fast: 64% of all rows are from 2025–2026. Reading them as raw counts misleads in three ways:

1. **Recent days are incomplete.** A complaint is published after the company responds or after 15 days. Measured daily counts keep growing for about 21 days.
2. **One product dominates.** Credit reporting is 91% of 2026 complaints. Pooled counts hide everything else.
3. **Industry-wide rises look like company problems.** When every card issuer rises 30%, none of them is unusual.

ComplaintRadar scores each company + product pair against its own history, adjusted for the product-wide trend. It scores only weeks that are complete, and it records a reason for every alert.

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    BULK[(CFPB bulk CSV<br/>~20M rows)]
    API[(CFPB search API<br/>daily, no key)]
  end

  subgraph Airflow["Airflow (Docker Compose, LocalExecutor)"]
    BF[backfill_complaints<br/>manual, resumable,<br/>one month per batch]
    DY[daily_complaints<br/>90-day reload window]
    WK[weekly_alerts<br/>complete weeks only]
    DQ{{DataQualityOperator<br/>YAML SQL rules<br/>error = stop, warn = log}}
  end

  subgraph BigQuery
    RAW[raw.complaints<br/>append new/changed rows only<br/>row hash, batch id, load ts]
    STG[staging.complaints<br/>typed, deduped, seed-mapped names]
    MARTS[marts<br/>fact_complaint · status_history<br/>dims · agg_company_product_week<br/>fact_alert · weekly_summary]
    OPS[ops<br/>pipeline_runs · dq_results<br/>quarantined_rows · arrival_snapshots]
  end

  BULK --> BF --> RAW
  API --> DY --> RAW
  RAW -->|one transaction:<br/>hash diff + MERGE| STG
  STG --> DQ --> MARTS
  MARTS --> WK -->|robust z + response z| MARTS
  WK -->|alert rows only| LLM[LLM summary<br/>numbers checked<br/>else template]
  LLM --> MARTS
  MARTS --> FAPI[FastAPI<br/>/alerts · /companies/id/trend · /health]
  MARTS --> PBI[Power BI<br/>Import mode]
  OPS --> PBI
  SEEDS[[seeds/*.csv<br/>version-controlled<br/>name mappings]] --> STG
```

**Daily DAG:** setup → extract (90 days, reconciled per day against the API total) → validate (quarantine ≤ 1%) → load + one-transaction MERGE → **staging DQ gate** → marts → **marts DQ gate** → arrival snapshot → record run.

Every task has retries and a timeout, and is idempotent; `tests/dags` enforces this for every DAG. Re-running a date adds nothing, because rows are appended only when their hash is new.

---

## Results (measured; nothing here is estimated)

All results come from the CFPB bulk file dated **2026-12-15**. They were produced locally with `make results`, which runs the same detection code the pipeline runs, with no cloud account. The files are in [`results/`](results/).

### Recent alerts (weeks up to 2026-11-16, the last complete week)

- **Volume:** [`results/alerts/recent_volume_alerts.csv`](results/alerts/recent_volume_alerts.csv) holds 20 alerts over the last 12 weeks. Two examples from week 2026-11-16, quoted as generated:
  - TClub Inc (Money transfer or virtual currency): 39 complaints, 6.0x the expected 6.
  - Unifin Inc. (Debt collection): 36 complaints, 3.6x the expected 10.
- **Response time:** [`results/alerts/response_snapshot_cohort_2026-11-09.csv`](results/alerts/response_snapshot_cohort_2026-11-09.csv) holds 24 alerts. Example: *"82% of 65,773 complaints sent to Experian Information Solutions Inc. (Credit reporting) in the week of 09 Nov 2026 were still open 30 days later, against 32% for other companies in the same product and week."*
- **Weekly summary:** [`results/summary/weekly_summary_example.md`](results/summary/weekly_summary_example.md). This is the template version, because no LLM key was used.

### Backtest against CFPB enforcement actions

The full report is [`results/backtest/report.md`](results/backtest/report.md); per-action results are in [`per_action.csv`](results/backtest/per_action.csv) and the threshold search in [`tuning_grid.csv`](results/backtest/tuning_grid.csv).

**Setup:**
- 18 enforcement actions, each with an official CFPB URL ([`backtest/enforcement_actions.csv`](backtest/enforcement_actions.csv)).
- Thresholds were tuned on actions filed 2013–2019 and reported on actions filed 2020-01-01 to 2025-06-30.
- Each week's complaints count as visible 15 days after the week ends.
- An action counts as "detected" if there was an alert for the same company and product group in the 365 days before filing.
- The **chance rate** is the detection rate that random filing dates would get from the same alerts.

| Model | Period | Detected | Chance rate | Median lead (days) | Alerts/week |
|---|---|---|---|---|---|
| Robust z (chosen) | tune | 1/8 | 21% | 338 | 0.56 |
| Robust z (chosen) | test | 1/10 | 24% | 155 | 2.16 |
| Week-over-week baseline | tune | 5/8 | 78% | 261 | 3.52 |
| Week-over-week baseline | test | 5/10 | 61% | 290 | 8.98 |

At an equal budget of about 1 alert a week (tune period), robust z detected 2/10 on test and week-over-week detected 3/10. In every model, 98–100% of alerts were not followed within 365 days by one of the 18 listed actions for the same company and product (the share for each model is in the report).

**What this means:**
- **Neither model beats chance at predicting enforcement actions.** The week-over-week "50%" comes from raising many more alerts, and it is still below its own chance rate.
- This is a weak result and is reported as such. Enforcement is an imperfect ground truth: actions follow multi-year investigations and often concern conduct consumers don't complain about at scale.
- The detector's job is to surface unusual complaint patterns for a human to read. These numbers say that you should not read an alert as a forecast of regulatory action.
- Response-time alerts are **not** backtested. The bulk file shows only final statuses, so any backtest would use future information.

---

## Setup

The full guide is [docs/setup.md](docs/setup.md). It covers the GCP project with billing enabled (MERGE does not work in the BigQuery sandbox), a least-privilege service account and a budget alert.

```bash
cp .env.example .env         # project id, key path OUTSIDE the repo, JWT secret; never commit .env
make install && make check   # ruff + mypy + pytest; no cloud credentials needed
make up                      # Airflow at http://localhost:8080
make smoke                   # settings check + free BigQuery dry run
# then, in the Airflow UI:
#   backfill_complaints  (max_months=1)  -> check the storage_report task output
#   backfill_complaints  (max_months=0)  -> load the rest; resumes if interrupted
#   unpause daily_complaints and weekly_alerts
```

**Without any cloud account:**

```bash
make install
make api        # read-only API on the committed results: http://127.0.0.1:8000/docs
make results    # rebuild results/ from the bulk file (downloads ~380 MB)
```

**CI** runs lint, mypy, unit tests, the Airflow image build with DAG integrity checks, and a secret scan. It is **manual only**: GitHub → Actions → ci → *Run workflow*.

### Repo layout

| Path | What it is |
|---|---|
| `dags/` | `backfill_complaints`, `daily_complaints`, `weekly_alerts`, `smoke_config` |
| `src/complaintradar/sources/` | Bulk download and month split; API extract with per-day reconciliation |
| `src/complaintradar/parsing.py`, `schema.py` | Header mapping, value cleaning, quarantine reasons |
| `src/complaintradar/sql/` | DDL, the ingest transaction, mart refresh, alert upsert, ops queries |
| `src/complaintradar/ingest.py`, `pipeline.py` | BigQuery loading and the steps the DAGs call |
| `src/complaintradar/dq/`, `operators/dq.py` | YAML rules and the custom `DataQualityOperator` |
| `src/complaintradar/detection/` | Volume (robust z) and response-time detectors |
| `src/complaintradar/backtest/`, `backtest/` | Evaluation code; the enforcement-action CSV |
| `src/complaintradar/api/` | FastAPI app and repositories (BigQuery and local) |
| `src/complaintradar/summary/` | Weekly summary: LLM plus number validator plus template |
| `src/complaintradar/bq.py` | The only way queries run: always sets `maximum_bytes_billed` |
| `seeds/` | Version-controlled product-group and company-name mappings |
| `scripts/` | Local results pipeline (no cloud) |
| `results/` | Committed outputs: alerts, backtest, summary, weekly aggregate |
| `docs/` | Phase 1 exploration, setup, [design decisions](docs/design_decisions.md), [Power BI spec](docs/powerbi_spec.md) |

---

## Design decisions (short version)

Every decision, with the alternatives I rejected, is in [docs/design_decisions.md](docs/design_decisions.md).

| Area | Decision | Rejected | Why |
|---|---|---|---|
| Storage | **Physical (compressed) billing**, full history | Cutting history | The full history is about 19 GB logical, and even history from 2025 only is about 12 GB, so cutting doesn't fit the free tier. A Parquet probe compressed 37x. The real size is checked after the first month loads. |
| Partitioning | **Monthly** on received date, clustered by company and product | Daily or yearly | Daily means about 5,500 partitions, over the limit of 4,000 per job. Yearly means each daily MERGE rewrites millions of rows. |
| Change detection | `FARM_FINGERPRINT` row hash **in SQL**; append only new hashes | Full daily copies; a hash computed in Python | Copies would blow the storage budget. A Python hash could disagree with the SQL one across sources. |
| Reload window | **90 days** | 60 days | Measured: about 31% of complaints are still "In progress" at 7–8 weeks. |
| Week completeness | Score a week only once it is **21 days** old | Scoring the latest week | Measured: daily counts reach about 100% of a normal day only after about 23 days. |
| Atomicity | One BigQuery **transaction** per batch, with rollback | Separate statements | A failure can't leave raw and staging out of step, so a re-run is a no-op. |
| Data quality | YAML rules → custom operator; `error` fails **without retry** | Retrying, or a third-party framework | A retry can't fix bad data and only re-bills the scans. |
| Detection | Median/MAD, a √expected floor, a leave-one-out product trend, min volume and ratio | Mean/SD; no trend adjustment | Robust to past spikes and zero-MAD series; ignores industry-wide rises. |
| Response time | Share still open at a fixed age vs peers | Mean days to close | There is no response-date field. A fixed age is comparable across cohorts. |
| Cost | `maximum_bytes_billed` on every query via `bq.run_query`, with a hard ceiling | A cap set per call | A cap that depends on remembering it every time will eventually be forgotten. |
| Serving | Read-only API, Power BI in Import mode | DirectQuery | DirectQuery bills BigQuery on every click. |
| LLM | Sees only alert rows; every number is checked; template fallback | Free-form generation | An invented number in a briefing for journalists does real harm. |

---

## Limitations

- **Not run end to end on GCP.** The BigQuery SQL, the DAGs' cloud steps and the Docker image are untested against real infrastructure. What has been checked:
  - every SQL template parses as BigQuery SQL;
  - the DAGs load in Airflow 3.4.1 and pass the retry and timeout checks;
  - all detection and backtest results come from the real bulk file through the same Python scoring code.
- **Enforcement actions are a poor ground truth, and the sample is small** (18 actions). The backtest shows no predictive value; see above.
- **Counts are not normalised for company size or customer base.** The CFPB publishes no denominator, so a large bank will always have more complaints than a small one. Detection compares each pair only with its own history.
- **The publication delay is approximated** as 15 days in the backtest. The `arrival_snapshots` table measures the real delay going forward.
- **Response-time history starts when the pipeline starts.** The bulk file contains only final statuses. The single-cohort snapshot in `results/` is fair, because every complaint in it was observed at the same age, but it can't be backtested.
- **Company names:** `seeds/company_name_map.csv` merges only case and punctuation variants (13 rows). Corporate families (parents and subsidiaries) are not merged.
- **Things for you to verify:**
  - `backtest/enforcement_actions.csv` (`verified_by_owner = no` on every row): each URL was checked to return HTTP 200, but you should confirm the company, product and date.
  - `seeds/company_name_map.csv`.
- **Docker:** the image installs the `summary` extra, which is not covered by Airflow's constraints file; check that the image build resolves it.

---

## Phase 1: data exploration (summary)

Measured on 2026-12-16; details in [docs/phase1_exploration.md](docs/phase1_exploration.md).

| Metric | Value |
|---|---|
| Rows | 19,870,247 (the bulk file matches the API's `total_record_count`) |
| Size | 379 MB zipped, 6.03 GB CSV, 15 columns (no narrative column) |
| Date range | 2011-12-01 to 2026-12-15 |
| Rows in 2024 / 2025 / 2026 | 2.73M / 5.44M / 7.19M |
| Credit reporting share, 2026 | 91.33% |
| Rows with date sent before date received | 7,050 (0.035%) |
| Logical size per row (2M-row sample) | 304–314 bytes; Parquet/zstd 8.1 bytes |

**Where the data differs from the brief:**
- There is no response-date field.
- API `format=json` returns 404 (CSV works), and nulls arrive as the string `None`.
- Counts take about 21 days to complete, longer than the 15-day publication rule suggests.

## Data licence

CFPB complaint data is published under CC0. This project is not affiliated with the CFPB.
