# ComplaintRadar

An early-warning system for US consumer-finance complaints. Every day it ingests the
[CFPB Consumer Complaint Database](https://www.consumerfinance.gov/data-research/consumer-complaints/)
and flags company + product pairs with abnormal complaint growth or worsening response times.

Intended users: consumer groups, journalists, and bank risk/compliance teams.

> Complaint counts are not adjusted for company size. A flag is a prompt to investigate, not proof of wrongdoing.

**Stack:** Python 3.11+, Apache Airflow (Docker Compose), BigQuery, FastAPI, Power BI, pytest, GitHub Actions.

## Status

| Phase | Scope | Status |
|---|---|---|
| 1 | Data exploration, cost estimate, schema proposal | ✅ done ([details](docs/phase1_exploration.md)) |
| 2 | Repo setup, Docker, CI | ✅ done ([setup](docs/setup.md)) |
| 3 | Backfill and raw layer | ⏳ next |
| 4 | Daily DAG, data quality, marts | |
| 5 | Detection | |
| 6 | Backtest | |
| 7 | API, dashboard spec, weekly summary | |
| 8 | README and cleanup | |

## Setup

Full instructions: [docs/setup.md](docs/setup.md) (GCP project, least-privilege service account, budget alert).

```bash
cp .env.example .env      # fill in project id, key path (outside the repo), JWT secret
make install && make check  # lint + mypy + unit tests; no cloud credentials needed
make up                   # Airflow 3.4.1 at http://localhost:8080 (LocalExecutor, Postgres)
make smoke                # settings check + free BigQuery dry run
```

### Repo layout
| Path | Purpose |
|---|---|
| `src/complaintradar/` | Python package: `config` (env settings), `logs` (JSON logging), `bq` (query guardrail), `orchestration` (task defaults) |
| `dags/` | Airflow DAGs |
| `tests/unit`, `tests/dags` | unit tests; DAG integrity (retries + timeouts on every task) |
| `docker/airflow/Dockerfile`, `docker-compose.yml` | local Airflow stack |
| `.github/workflows/ci.yml` | lint, mypy, tests on 3.11/3.12; Airflow image build + DAG integrity; secret scan |
| `exploration/`, `docs/` | Phase 1 profiling scripts and write-ups |

## Phase 1 results

Measured on 2026-12-16 against the bulk file (`complaints.csv.zip`, published 2026-12-15) and the public search API.
Reproduce with the scripts in [`exploration/`](exploration/). The full profile output is in
[`exploration/profile_report.json`](exploration/profile_report.json).

### The dataset

| Metric | Value |
|---|---|
| Rows | 19,870,247 (the bulk file matches the API's `total_record_count`) |
| Size | 379 MB zipped, 6.03 GB CSV |
| Columns | 15, with no narrative, consent or disputed columns |
| Date range | 2011-12-01 to 2026-12-15 |
| Complaint ID | integer, 0 duplicates |
| Rows in 2024 / 2025 / 2026 | 2.73M / 5.44M / 7.19M (64% of all rows are from 2025–2026) |
| Credit reporting share, 2026 | 91.33% |
| Top 3 credit bureaus' share of all rows | 79% |
| Distinct companies | 8,267 (4,250 with fewer than 10 complaints ever) |
| Distinct product names | 21, across three product-taxonomy eras |
| Rows with date sent before date received | 7,050 (0.035%) |

### What differs from common assumptions
- **There is no response-date field.** Response time has to be proxied:
  - by the share still "In progress" at a fixed age, measured from our own status snapshots;
  - by the `Timely response? = No` share.
- **Complaints appear the same day with status "In progress",** but daily counts keep growing for about 21 days. One snapshot, same weekday compared 2–3 weeks earlier:

  | Age of received date | Share of a normal day's count |
  |---|---|
  | 8 days | ~71% |
  | 14 days | ~86% |
  | 23 days | ~100% |

- **Statuses settle late.** About 31% of complaints are still "In progress" at 7–8 weeks old, and almost none at 3+ months.
- **API quirks:**
  - `format=json` returns 404; `format=csv` works.
  - Nulls arrive as the string `None`.
  - `date_received_max` is inclusive.
  - Received dates are UTC timestamps, and the bulk file stores the UTC date.

### Storage cost (BigQuery free tier: 10 GiB storage, 1 TiB queries per month)
- Measured logical size, 2M-row sample: 304–314 bytes per row. Three persisted layers over the full history come to **~19 GB logical, growing ~1 GB/month**.
- Shortening the history doesn't help much: starting in 2025 still leaves ~12 GB.
- The same sample takes 8.1 bytes per row as Parquet/zstd. That is only a proxy, but it suggests that **physical (compressed) storage billing** keeps the full history within the free tier.
- Before the full backfill, Phase 3 loads one month and measures real storage with `INFORMATION_SCHEMA.TABLE_STORAGE`.
- Estimated queries: ~120–240 GB a month, well under the 1 TiB free tier. Every query sets `maximum_bytes_billed`.

### Proposed layers
`raw` (append-only, hash-based change detection) → `staging` (typed, latest state, seed-mapped names) →
`marts` (`fact_complaint` partitioned monthly by received date and clustered by company and product,
`complaint_status_history`, dims, `agg_company_product_week`, `fact_alert`) → `ops` (runs, DQ results,
quarantine, arrival snapshots). See [docs/phase1_exploration.md](docs/phase1_exploration.md#3-schema-proposal).

## Reproduce Phase 1

```bash
mkdir -p data/bulk
curl -sS -o data/bulk/complaints.csv.zip https://files.consumerfinance.gov/ccdb/complaints.csv.zip
python -I exploration/profile_bulk.py data/bulk/complaints.csv.zip exploration/profile_report.json
pip install pyarrow
python -I exploration/compression_probe.py data/bulk/complaints.csv.zip 2000000 /tmp/probe.parquet
```

## Data licence
CFPB complaint data is published under CC0. This project is not affiliated with the CFPB.
