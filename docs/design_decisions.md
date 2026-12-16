# Design decisions, phases 3–8

Each section covers what was built, the decision, the alternatives I rejected and why, and three interview questions. For Phase 1 see [phase1_exploration.md](phase1_exploration.md); for Phase 2 see [setup.md](setup.md).

---

## Phase 3: Backfill and raw layer

**Built:**
- `sources/bulk.py`: streams the 6 GB CSV out of the zip and writes per-month Parquet. It keeps a resumable manifest.
- `parsing.py`: maps the header and refuses unknown columns. It also cleans values (`""` and `"None"` become NULL), normalises dates to the UTC date, and sends bad rows to quarantine with a reason.
- `ingest.py` plus `sql/ingest/ingest_batch.sql`: a single BigQuery transaction per batch.
- `dags/backfill_complaints.py`: manual. Its `max_months` param defaults to 1, which acts as the storage gate.

**Decisions:**

| Decision | Rejected alternative | Why |
|---|---|---|
| One batch per received month | One whole-file batch | Staging and fact are partitioned by month, so a month batch's MERGE prunes to one partition. A month is also the natural unit to resume from: `ops.backfill_progress` lists finished months, and they are skipped. |
| Row hash = `FARM_FINGERPRINT` over the normalised columns, computed **in SQL** | Hash in Python | Bulk rows and API rows go through the same SQL, so the same complaint hashes the same whatever its source. Two hash implementations could disagree and look like millions of fake "changes". |
| raw appends only rows whose hash differs from staging's current hash | Appending a full daily copy | At 2026 volumes a 90-day reload is about 1.8M rows a day (7.19M rows in 2026 ÷ 365 × 90), and most are unchanged since the day before. Full copies would add about 0.5 GB a day of logical storage (304–314 bytes a row, measured in Phase 1). |
| Removal detection only behind a guard (each day ≥ 90% of staging's count) | Always marking missing complaints as removed | A partial API extract would otherwise "remove" live complaints. |
| Everything inside `BEGIN TRANSACTION … EXCEPTION … ROLLBACK` | Separate statements | A failure halfway can't leave raw updated while staging isn't. Re-running the batch is then a no-op. |
| Raw columns stored as STRING, typed in staging | Typing on load | Raw keeps exactly what was published, so a type change at the source can't fail the load and lose data. |
| Load jobs from Parquet | Streaming inserts | Load jobs are free and atomic, and leave no streaming buffer that blocks DML. |

**Interview questions:**
1. A re-run of the same month must not create duplicates. Walk through exactly which mechanism prevents it in raw, staging and status history.
2. Why compute the row hash in SQL rather than in the Python loader, and what would the failure look like if the two sources normalised a field differently?
3. The backfill defaults to loading one month. What are you measuring after that month, and what would make you shorten the history?

---

## Phase 4: Daily DAG, data quality, marts

**Built:**
- `dags/daily_complaints.py`: setup → extract (90-day window) → validate → load + MERGE → **staging DQ gate** → marts → **marts DQ gate** → arrival snapshot → record run.
- `operators/dq.py`: `DataQualityOperator`, written from scratch.
- `dq/rules.yml`: 12 rules. They cover uniqueness, null rate, accepted values, freshness, row-count drift, and date sent not before date received, each set to `error` or `warn`.
- `sql/marts/refresh.sql`: one transaction that deletes and reinserts fact and aggregates from the window start, then rebuilds the dims.

**Decisions:**

| Decision | Rejected alternative | Why |
|---|---|---|
| A 90-day reload window | 60 days, as in the brief | Phase 1 measured about 31% of complaints still "In progress" at 7–8 weeks. 60 days would freeze statuses that are still changing. The window is a single setting (`CR_RELOAD_WINDOW_DAYS`). |
| Per-day reconciliation against the API's own total (0.5% tolerance) | Trusting the CSV export | The check catches truncated exports. Exact equality would fail on records published between the two calls. |
| Quarantine above 1% stops the DAG without retry | Loading the good rows and moving on | More than 1% malformed rows means the source format changed, and a retry can't fix that. |
| DQ `error` raises `AirflowFailException` (no retry) | A normal exception | Retrying a failed data check only re-bills the scans. `warn` results are stored and the DAG continues. |
| DQ rules as YAML rendered into SQL, with identifier regexes | Great Expectations / dbt tests | The brief asked for a from-scratch operator. The regex check means YAML can't inject SQL. Each rule returns one observed value, so results compare across runs in `ops.dq_results`. |
| Marts rebuilt from the window start inside a transaction | MERGE into each mart | Aggregates have no natural key that survives a complaint changing product. Delete-and-insert over the pruned partitions is simpler and just as idempotent. |
| `max_active_runs=1` | Parallel runs | Daily windows overlap by 89 days, so two runs at once would race on the same rows. |
| `is_complete` flag on weekly aggregates (21-day lag) | Hiding recent weeks | Recent weeks stay visible but are marked. Detection and the dashboard read the flag. |
| Daily arrival snapshot | Nothing | The bulk file only shows the latest state, so the real publication lag can only be measured from now on. This builds the evidence. |

**Interview questions:**
1. Your DQ operator fails without retry on an `error` rule but the extract task retries 2 times. Why the difference?
2. A complaint changes product group from "Debt collection" to "Credit reporting". Trace what happens in raw, staging, status history, fact and the weekly aggregates.
3. How would you know if 90 days is still too short a reload window a year from now?

---

## Phase 5: Detection

**Built:**
- `detection/volume.py`: robust z-score against each pair's own trailing 26-week median and MAD, adjusted for the product-wide trend.
- `detection/response.py`: the share of complaints still open at a fixed age, compared with peers in the same product using a two-proportion z-test.
- Every alert carries a plain-English `reason`.

**Volume method:** `expected = median_26w × product_trend_ratio`, and `scale = max(1.4826 × MAD × product_trend_ratio, √expected)`. An alert needs all of the following:
- z ≥ 4
- observed ≥ 20
- observed / expected ≥ 1.5
- at least 13 weeks of history

**Decisions:**

| Decision | Rejected alternative | Why |
|---|---|---|
| Median + MAD | Mean + standard deviation | One past spike inflates the SD and hides the next spike. Median and MAD ignore up to half of the history being odd. |
| Poisson floor `√expected` when MAD = 0 | Skipping zero-MAD pairs, or adding a fixed epsilon | Small, steady series have MAD = 0, which gives a near-infinite z. Counts are roughly Poisson, so √expected is the natural noise floor. |
| A leave-one-out product trend ratio | No adjustment, or the product total including the company | If every credit-card issuer rises 30%, none of them should be flagged. Leaving the company out stops a giant (Experian is a large share of credit reporting) from being its own baseline. |
| min_ratio 1.5 as well as z | z alone | On huge series a +3% wobble is a big z but not news. The ratio makes the alert mean "materially more". |
| Each product scored separately | One model over all products | Credit reporting is 91% of 2026 volume and would drown every other product. |
| Response scored by open share at a fixed age vs peers | Mean days-to-close | There is no response-date field. A fixed age makes old and new cohorts comparable, and the peer comparison removes CFPB-wide processing slowdowns. |

**Interview questions:**
1. Why median/MAD and not mean/SD? Give a concrete series where the SD-based detector misses a spike.
2. What happens to your z-score when MAD is zero, and why is √expected a defensible floor?
3. Industry-wide, credit reporting complaints jump 40% in one week. Walk through why your detector does or does not flag each bureau.

---

## Phase 6: Backtest

**Built:**
- `backtest/enforcement_actions.csv`: 18 CFPB enforcement actions. Each URL was checked to return HTTP 200 and has its CFPB product tags. The `verified_by_owner` column is set to `no` until you check each row.
- `backtest/evaluate.py` and `scripts/run_backtest.py` produce everything in `results/backtest/`.

**Method:**
- Tune on actions filed 2013–2019; report on actions filed 2020-01-01 to 2025-06-30.
- An alert is dated 15 days after its week ends, approximating publication.
- "Detected" means an alert for the same company and product group in the 365 days before the filing.
- Each model is compared against its own **chance rate**: the detection rate you would get if the filing dates were random. This matters because a noisy model with many alerts "detects" everything.

**Result (honest):**
- The robust-z model detected 1/8 (tune) and 1/10 (test), which is **below its chance rate** (21% and 24%).
- Week-over-week detected more (5/8, 5/10), but it raised about 6× (tune) and 4× (test) as many alerts, and it is also below its chance rate.
- At an equal budget of about 1 alert a week, the two are close: robust z 2/10, week-over-week 3/10 (test).
- **There is no evidence here that complaint spikes predict enforcement actions.** That is a plausible finding in itself:
  - enforcement follows multi-year investigations;
  - many actions concern conduct that consumers don't complain about at scale.

**Decisions:**

| Decision | Rejected alternative | Why |
|---|---|---|
| Report against a chance rate | Reporting the raw detection rate only | Without it, week-over-week's 50% looks good. It is below what random dates would get. |
| Response-time alerts not backtested | Backtesting them anyway | The bulk file shows only final statuses. Any "still open at 30 days" figure for a past week would use future information. |
| Threshold chosen on the tune split under an alert budget (≤ 20/week) | Picking the best test result | Picking on the test split is overfitting to 10 data points. |
| 18 actions, every URL checked | 25+ actions found by search | The brief forbids invented actions. Each row was taken from the CFPB's own enforcement listing. |

**Interview questions:**
1. Your model is below its chance rate. What does that mean, and why is it still worth shipping as a monitoring tool?
2. Why can't you backtest the response-time detector on this file? What would you need to collect to make it possible?
3. Enforcement actions are an imperfect ground truth. Name two better (or complementary) ways to judge whether the alerts are useful.

---

## Phase 7: API, dashboard spec, weekly summary

**Built:**
- `api/app.py` and `api/repository.py`:
  - A read-only FastAPI app serving `/alerts`, `/companies/{id}/trend` and `/health`.
  - Two backends behind one Protocol: BigQuery (parameterised, byte-capped queries) and local, which reads `results/` with no cloud account needed.
- `docs/powerbi_spec.md`: tables, relationships, DAX measures and three page layouts.
- `summary/weekly.py`: the weekly summary.
  - The LLM (LangChain + `langchain-anthropic`, model `claude-opus-5-5`) sees only the computed alert fields.
  - Every number in its output is checked against those inputs. If any check fails, the call fails or the model refuses, a deterministic template is used instead.
  - Example: `results/summary/weekly_summary_example.md`. It shows the template, because no API key was used.

**Decisions:**

| Decision | Rejected alternative | Why |
|---|---|---|
| A Repository Protocol with local and BigQuery backends | BigQuery calls inside the endpoints | Tests use a fake repository, the API runs on committed results, and endpoint code doesn't change between backends. |
| Every response carries the disclaimer | Disclaimer only in the docs | The API output may be quoted out of context; the caveat travels with it. |
| `limit` capped at 500, string params capped at 100 chars, a 1 GB byte cap per query | No limits | A public read-only API still needs bounded cost per request. |
| A number check plus a template fallback | Trusting the LLM, or using a template only | An LLM reads better, but an invented number in a briefing for journalists does real damage. The check allows only numbers that appear in the rows (or counts of them). |
| Volume and response alerts listed separately in the template | One list ranked by score | The two scores are on different scales. A single ranking always puts the response z-scores first. |
| Power BI Import mode, no complaint-level table | DirectQuery | With DirectQuery every slicer click would be a billed BigQuery job. |

**Interview questions:**
1. How does your summary validator decide a number is "supported", and what kind of false statement could still pass it?
2. Why does the API have a local backend at all? What does it let you test that the BigQuery backend doesn't?
3. Why Import mode in Power BI, and what would make you switch to DirectQuery?

---

## Phase 8: README and cleanup

**Done:**
- README with an architecture diagram, results and limitations.
- CI set to manual only (`workflow_dispatch`).
- Lint config: `E501` is left to the formatter, and `pandas-stubs` was dropped (too many false positives on DataFrame code).
- `results/` is committed, so the numbers can be checked without running anything.

**Interview questions:**
1. Which numbers in this README were measured, and how would a reviewer reproduce each one?
2. What are the three most important limitations of this project, and which one would you fix first?
3. If this ran in production for a year, what would you monitor to know that the detector itself has gone stale?
