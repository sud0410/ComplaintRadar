# Phase 1: Data exploration, cost estimate, schema proposal

Inspected on 2026-12-16. Sources: bulk file `complaints.csv.zip` (Last-Modified 2026-12-15 10:15 GMT) and the
public search API (`_meta.last_indexed` 2026-12-15 12:00 ET). Every number below was measured. The scripts and
outputs are in `exploration/`. The API samples are in `data/api_samples/`, which is gitignored.

## 1. What the data actually looks like

| Fact | Measured | Matches the brief? |
|---|---|---|
| Rows in bulk file | **19,870,247**, the same as the API `total_record_count` | brief said 18M+; it is now ~19.9M |
| Bulk size | 379 MB zipped, **6.03 GB** CSV | stream it: profile peak RSS was 23 MB |
| Columns | **15**: Date received, Product, Sub-product, Issue, Sub-issue, Company public response, Company, State, ZIP code, Tags, Submitted via, Date sent to company, Company response to consumer, Timely response?, Complaint ID | **Differs:** there is no narrative column at all, and no "Consumer consent provided?" or "Consumer disputed?" |
| Complaint ID | integer, unique, 0 duplicates, max 35,542,351 | yes |
| Date range | 2011-12-01 to 2026-12-15 | |
| Volume skew | 2024: 2.73M, 2025: 5.44M, 2026: 7.19M rows. **64% of all rows arrived in 2025–2026.** Nov 2026: 735k | important for the cost estimate |
| Credit reporting share, 2026 | **91.33%** (6,564,669 rows) | yes |
| Top 3 bureaus | TransUnion 5.50M, Equifax 5.28M, Experian 4.99M = **79% of all rows** | |
| Distinct companies | 8,267; **4,250 have fewer than 10 complaints ever** | justifies a minimum-volume threshold |
| Product names | **21 values, from 3 taxonomy eras** (e.g. `Credit reporting`, then `Credit reporting, credit repair services, or other personal consumer reports`, then `Credit reporting or other personal consumer reports`) | needs a product seed map |
| Date sent before date received | **7,050 rows (0.035%)** | real source quirk, so the DQ rule must not be `error` per row |
| Sent lag | 94% sent the same day; 18,294 rows lag more than 60 days | |
| Nulls | Tags 95.7%, Company public response 44.5%, Sub-issue 4.8%, Sub-product 1.2%, State 64,464, ZIP 4,404, Company response 21, Issue 6 | |
| State | 63 two-letter codes plus `UNITED STATES MINOR OUTLYING ISLANDS` (1,683 rows) | accepted-values rule must allow it |
| Tags | multi-valued string, e.g. `Older American, Servicemember` | parse into two booleans |
| Response time | **No "date company responded" field exists** | **Differs:** see §3 |

### API behaviour (differs from what most docs and blog posts imply)
- `format=json` returns **404**. `format=csv` works and returns a whole date range in one response, with the same 15 columns as the bulk file.
- In the API CSV, **nulls are the literal string `None`**, while the bulk file uses empty strings. The parser must normalise both.
- The API gives `Date received` as a UTC timestamp (`2026-11-02T00:33:03.000Z`). The bulk gives a date (`2026-11-02`). I checked 7 IDs: the bulk date is the **UTC date**, not US Eastern, so staging uses `DATE(ts, 'UTC')`.
- `date_received_max` is **inclusive**. A one-day query is `min=D&max=D`.
- The search endpoint accepts `size=10000` in one page and supports `frm` and `search_after`. The `trends` endpoint returned HTML, not JSON, so we don't use it.
- `has_narrative=true` matched every row since 2026-08-01, so the filter is meaningless now. We don't depend on narratives.

### Publication lag: brief vs data
The brief says complaints are published after the company responds or after 15 days. The data shows complaints
appear **the same day with status `In progress`** (2026-12-15 has 1,136 rows, all in progress), but the daily
count keeps growing for about three weeks. Same-weekday comparison, single snapshot taken 2026-12-16:

| Received | Age (days) | Count | Same weekday 2–3 weeks earlier | Ratio |
|---|---|---|---|---|
| Tue 12-08 | 8 | 24,081 | Tue 11-17: 33,949 | ~71% |
| Fri 12-04 | 12 | 26,577 | Fri 11-20: 32,253 | ~82% |
| Wed 12-02 | 14 | 29,112 | Wed 11-18: 33,822 | ~86% |
| Mon 11-23 | 23 | 27,895 | Mon 11-16: 27,089 | ~103% |

**Conclusion:** treat a day as incomplete until it is about 21 days old, not 15. A single snapshot cannot separate
the trend from the lag, so the pipeline will store daily count snapshots in `ops.arrival_snapshots` and measure the
arrival curve directly. The cutoff becomes a config value backed by our own data.

### Status changes last longer than the 60-day window
Share of complaints still `In progress`, by received date (API, 2026-12-16): about 50% for complaints received 3–5
weeks ago and about 31% at 7–8 weeks (late October). The bulk file shows only 510 still open from September and 63
from August. **Statuses mostly settle between day 60 and day 90**, so a 60-day reload misses the last part of the
status changes.

### The response-time signal is real
In-progress share for the same two received-date windows:

| Company | Received 10-26..11-08 | Received 11-10..11-23 |
|---|---|---|
| Experian | 82.6% | 81.5% |
| TransUnion | **5.0%** | **63.2%** |
| Equifax | 0.1% | 2.3% |
| Capital One | 8.5% | 37.2% |

The younger cohort is partly open simply because it is younger. But Equifax at the same age is at 2%, so
TransUnion's jump is not just age. This is the kind of signal `response` alerts should catch. To compare fairly we
must measure **the share still open at a fixed age**, not the share open today.

## 2. Storage and query cost estimate

### Bytes per row, measured on a 2M-row sample (`exploration/compression_probe.py`)
- Logical bytes per row with every column as STRING (raw-like): **313.9**
- Logical bytes per row with dates and ID typed (staging-like): **303.9**
- Parquet+zstd bytes per row: **8.1**, a 37× reduction. This is only a proxy: BigQuery's Capacitor format will compress differently.

### Logical storage, full history (19.87M rows)

| Table | Bytes per row (est.) | Size |
|---|---|---|
| raw.complaints (314 + load_ts, batch_id, row_hash) | ~352 | ~7.0 GB |
| staging.complaints (typed + canonical names + hash) | ~330 | ~6.6 GB |
| marts.fact_complaint (dimension keys replace the long names) | ~260 | ~5.2 GB |
| status history, dimensions, aggregates, alerts, ops | | <0.2 GB |
| **Total** | | **~19 GB, growing ~1 GB/month** |

**Shortening the history barely helps,** because the volume is concentrated in recent years:

| History from | Rows | Logical total |
|---|---|---|
| 2011 (all) | 19.9M | ~19 GB |
| 2023-01-01 | 16.7M | ~16 GB |
| 2025-01-01 | 12.6M | ~12 GB |
| 2026-01-01 | 7.2M | ~6.8 GB, over 10 GB within about 3 months |

Shortening the history would also wreck the backtest. CFPB enforcement activity fell sharply in 2025–2026, so most
of the 15–25 past actions will come from 2019–2024. That makes the pre-2025 complaint history the part we need most.

### Recommendation: physical (compressed) storage billing, with a measurement gate
- BigQuery pricing (checked 2026-12-16): the **first 10 GiB per month is free for both logical and physical storage**.
  Physical active storage costs about $0.04 per GiB-month against about $0.023 for logical. Under physical billing,
  **time travel and fail-safe bytes are billed**; under logical billing they are not.
- At a conservative 5× compression (the Parquet proxy showed 37×), the base data is ~3.8 GB. MERGE rewrites the
  recent partitions daily, which adds time-travel and fail-safe bytes. With `max_time_travel_hours = 48`, those are
  held for 2 + 7 days. My worst-case estimate is up to ~3 GB, for a total of ~4–7 GB. Even if we overshoot, 15 GiB
  physical would cost about $0.20 a month.
- **Gate in Phase 3:** load one month first, read `INFORMATION_SCHEMA.TABLE_STORAGE` (active, time-travel and
  fail-safe physical bytes), extrapolate, and only then run the full backfill. If the projected total is above 8 GB,
  the fallback is to make staging a per-batch table instead of a persisted copy. That cuts about 35%.
- Note: a dataset's storage billing model can't be switched back for 14 days after a change.

### Queries (1 TiB free per month; billed on logical bytes even under physical storage)
- Backfill: a one-off, roughly 60–100 GB in total. It is split into resumable jobs, each with its own `maximum_bytes_billed`.
- Daily run (90-day window, see §3): MERGE source ~2.5M rows plus the target's recent partitions, then DQ checks and the mart refresh. Roughly 4–8 GB per run, so about **120–240 GB a month**.
- Weekly scoring and the backtest read only the aggregate tables: under 1 GB.
- Power BI: **Import mode** from the aggregate and alert tables plus the last 13 months of the fact table. DirectQuery on a 20M-row fact table would burn quota.
- Default cap: `maximum_bytes_billed = 10 GB` per query, with tighter caps per task in config. Each run's bytes billed are logged to `ops.pipeline_runs`.

## 3. Schema proposal

Four datasets (`cr_raw`, `cr_staging`, `cr_marts`, `cr_ops`). All use physical billing, the US multi-region, and 48 h time travel.

### Partitioning
`fact_complaint` and `staging.complaints` are partitioned **monthly** on `date_received`: about 181 partitions for
2011-12 to 2026-12. Daily partitioning would give about 5,500 partitions, well above BigQuery's 4,000-partitions-per-job
modification limit, so the backfill could not write in one job. Yearly partitions would make every daily MERGE
rewrite all of 2026 (7M rows). Both tables are clustered by `company_id`, `product_id`.

### raw.complaints (append-only)
- the 15 source columns, as STRING, exactly as received
- `source` (`bulk` | `api`), `batch_id`, `loaded_at`
- `row_hash INT64`: `FARM_FINGERPRINT` of the canonical business columns after normalising `None` to NULL and the timestamp to a UTC date, so a bulk row and an API row for the same state hash identically

The hash is computed in SQL, not Python, so there is one implementation of it. Each batch first lands in a 1-day
temp table, and only rows whose hash differs from the current `staging.complaints.row_hash` are appended.

Raw is partitioned by `DATE(loaded_at)` and clustered by `complaint_id`.

### staging.complaints (MERGE target, latest state)
Columns:
- `complaint_id INT64`
- dates: `date_received DATE`, `date_sent DATE`
- source text: `product_raw`, `sub_product`, `issue`, `sub_issue`, `company_raw`, `state`, `zip_code STRING` (leading zeros)
- derived and typed: `product_id`, `company_id` (from the seeds), `submitted_via`, `company_response`, `company_public_response`, `timely BOOL`, `tag_older_american BOOL`, `tag_servicemember BOOL`
- `has_date_anomaly BOOL`
- tracking: `row_hash`, `first_seen_at`, `last_changed_at`, `last_seen_at`, `is_removed BOOL`

`is_removed` handles complaints that disappear from the source. It can only be detected inside the reload window,
or during a bulk reconcile.

### Seeds (version-controlled CSVs)
- `seeds/company_name_map.csv`: raw name → canonical name. The default is identity; overrides are reviewed by hand. The crude
  normaliser found 63 variant groups. Some are real variants (`OneMain Finance Corporation` / `ONEMAIN FINANCE CORPORATION`).
  Others are **different companies** (`INDEPENDENT BANK CORP.` / `INDEPENDENT BANK GROUP, INC.`,
  `Credit Corp Solutions Inc.` / `Credit Solutions`). That is why we use a reviewed seed rather than auto-merging names.
- `seeds/product_map.csv`: (product, sub_product) → `product_group`. Keyed on the pair because some old products combine two of
  today's (`Credit card or prepaid card`, `Consumer Loan`).

### Marts
- **fact_complaint**: one row per complaint, latest state. Columns from staging, with `company_id`/`product_id` replacing the names, plus `days_to_sent`, `is_closed`, `relief_type`.
- **complaint_status_history**: an SCD2 table over (`company_response`, `company_public_response`, `timely`), with `valid_from`/`valid_to` set to load timestamps.
  - It is seeded only with complaints that were **open at backfill time** (626,762). Closed complaints have no history we could have observed.
  - It records changes seen since then. This table is what makes "share still open at age N days" measurable from now on.
- **dim_company**: `company_id`, canonical name, first and last complaint date, lifetime complaints.
- **dim_product**: `product_id`, `product_group`, taxonomy era.
- **dim_date**: date, ISO week start (Monday, UTC-based), month, `is_complete_as_of` helper.
- **agg_company_product_week**: `week_start`, `company_id`, `product_id`, `n_complaints`, `n_untimely`, `n_open_at_14d`, `n_open_at_30d`, `n_relief`, `is_complete`, `computed_at`. It is sparse: only non-zero pairs.
  `agg_product_week` holds the product-wide totals used to adjust for the industry trend.
- **fact_alert**: `alert_id` (a deterministic hash of week, company, product, alert_type and model_version, so a re-run upserts instead of duplicating), `week_start`, `company_id`, `product_id`,
  `alert_type` (`volume` | `response`), `observed`, `baseline_median`, `baseline_mad`, `robust_z`, `product_trend_ratio`, `score`,
  `reason` (plain English), `model_version`, `params JSON`, `created_at`.

### Ops
- **pipeline_runs**: run_id, dag_id, task_id, logical_date, batch_id, status, rows_in, rows_new, rows_changed, bytes_billed, started_at, ended_at, error.
- **dq_results**: run_id, rule_id, table, severity, status, observed, threshold, checked_at.
- **quarantined_rows**: batch_id, complaint_id, raw_record JSON, rule_id, reason, quarantined_at.
- **arrival_snapshots** (added): as_of_date, date_received, product_id, n. It measures how complete a received date is at each age.

## 4. Decisions for you (my recommendation first)

1. **Storage:** physical billing plus the Phase 3 measurement gate, keeping full history. The alternative was cutting history, which saves little and hurts the backtest.
2. **Daily reload window: 90 days rather than 60.** Evidence: ~31% of complaints are still open at 7–8 weeks, and almost none at 3+ months. The cost is about 2.5M rows (~440 MB of CSV) pulled per day. The window stays a config value.
3. **Completeness cutoff:** score a week only once its last day is at least 21 days old (measured), not 15. For the backtest, I'll follow your 15-day delay assumption and report 21 days as a sensitivity check.
4. **Response time:** there is no response-date field. Proposal:
   - The historical metric is `timely = No` share. It is final-state data and provisional for open complaints, so it is **not backtested**.
   - The forward metric is "share still open N days after `date_sent`", taken from status history. It becomes available about 30 days after the pipeline starts.
