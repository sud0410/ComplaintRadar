# Power BI specification

This is a build spec. The `.pbix` is not in the repo: you build it from this document. It covers three pages: **Alert overview**, **Company detail** and **Pipeline health**.

## 1. Connection and storage mode

- Connector: **Google BigQuery** (Get Data → Database → Google BigQuery), signed in with an account that has `BigQuery Data Viewer` on `cr_marts` and `cr_ops`, plus `BigQuery Job User` on the project.
- **Import mode for every table.** Do not use DirectQuery.
  - DirectQuery sends a BigQuery query for every visual on every interaction. Each of those queries is billed and needs its own byte cap. With Import, a refresh is a single read of small tables.
- **Do not import `fact_complaint`** (~20M rows). Every page here runs on the weekly aggregates. Leaving it out keeps the model small and the refresh cheap.
- Scheduled refresh: once a day, after `daily_complaints` finishes (it is scheduled for 06:00 UTC). Alerts only change weekly, on Tuesday.

Approximate refresh read size, from the local build of the same aggregate: `agg_company_product_week` is about 1M rows at company × product-group × week over all history. Check the real size in BigQuery (`INFORMATION_SCHEMA.TABLE_STORAGE`) before relying on this.

## 2. Tables to import

| Power BI table | Source | Notes |
|---|---|---|
| `Alerts` | `cr_marts.fact_alert` | One row per alert. `reason` is the plain-English text. |
| `WeeklySummary` | `cr_marts.weekly_summary` | One row per week; `method` = llm or template. |
| `CompanyWeek` | `cr_marts.agg_company_product_week` | Weekly counts per company + product. |
| `ProductWeek` | `cr_marts.agg_product_week` | Weekly counts per product (industry trend). |
| `DimCompany` | `cr_marts.dim_company` | `company_id`, `company`, first and last complaint dates. |
| `DimProduct` | `cr_marts.dim_product` | `product_id`, `product_group`. |
| `DimWeek` | Power Query: reference `cr_marts.dim_date`, keep `week_start` and `week_is_complete`, remove duplicates | One row per ISO week. A relationship needs a unique key, and `dim_date.week_start` repeats 7 times. |
| `PipelineRuns` | `cr_ops.pipeline_runs`, filtered in Power Query to the last 90 days of `started_at` | |
| `DQResults` | `cr_ops.dq_results`, last 90 days of `checked_at` | |
| `Quarantine` | `cr_ops.quarantined_rows`: `batch_id`, `reason`, `quarantined_at` only | Leave out `raw_record` (large, and not needed for counts). |

## 3. Relationships

All relationships are single-direction, from dimension to fact, many-to-one.

| From (many) | To (one) | Key |
|---|---|---|
| `Alerts[company_id]` | `DimCompany[company_id]` | company_id |
| `Alerts[product_id]` | `DimProduct[product_id]` | product_id |
| `Alerts[week_start]` | `DimWeek[week_start]` | week_start |
| `CompanyWeek[company_id]` | `DimCompany[company_id]` | company_id |
| `CompanyWeek[product_id]` | `DimProduct[product_id]` | product_id |
| `CompanyWeek[week_start]` | `DimWeek[week_start]` | week_start |
| `ProductWeek[product_id]` | `DimProduct[product_id]` | product_id |
| `ProductWeek[week_start]` | `DimWeek[week_start]` | week_start |
| `WeeklySummary[week_start]` | `DimWeek[week_start]` | week_start |

`PipelineRuns`, `DQResults` and `Quarantine` are not related to anything; they stand alone on the health page.

Response-time alerts store the cohort's `week_start` (the week the complaints were sent to the company). The visuals label it "week" for both alert types. The reason text spells out which week it is.

## 4. DAX measures

Put these in a `_Measures` table.

```DAX
Complaints = SUM ( CompanyWeek[n_complaints] )

Complaints (complete weeks) =
CALCULATE ( [Complaints], DimWeek[week_is_complete] = TRUE () )

Industry complaints =
CALCULATE ( SUM ( ProductWeek[n_complaints] ), REMOVEFILTERS ( DimCompany ) )

Company share of product % =
DIVIDE ( [Complaints], [Industry complaints] )

Untimely % = DIVIDE ( SUM ( CompanyWeek[n_untimely] ), [Complaints] )

In progress % = DIVIDE ( SUM ( CompanyWeek[n_in_progress] ), [Complaints] )

Relief % = DIVIDE ( SUM ( CompanyWeek[n_relief] ), [Complaints] )

Alerts = COUNTROWS ( Alerts )

Volume alerts = CALCULATE ( [Alerts], Alerts[alert_type] = "volume" )

Response alerts = CALCULATE ( [Alerts], Alerts[alert_type] = "response" )

Companies alerted = DISTINCTCOUNT ( Alerts[company_id] )

Latest alert week = MAX ( Alerts[week_start] )

Alerts latest week =
VAR wk = [Latest alert week]
RETURN CALCULATE ( [Alerts], DimWeek[week_start] = wk )

Alerts 12w avg =
VAR wk = [Latest alert week]
RETURN
    DIVIDE (
        CALCULATE ( [Alerts], DimWeek[week_start] > wk - 84, DimWeek[week_start] <= wk ),
        12
    )

Complaints 26w median =
-- The detector's baseline, for the trend chart: median weekly count over the 26 complete
-- weeks before the week in context. Matches the scoring window when used with one company + product.
VAR wk = MAX ( DimWeek[week_start] )
VAR hist =
    CALCULATETABLE (
        VALUES ( DimWeek[week_start] ),
        DimWeek[week_start] < wk,
        DimWeek[week_start] >= wk - 182,
        DimWeek[week_is_complete] = TRUE (),
        REMOVEFILTERS ( DimWeek )
    )
RETURN MEDIANX ( hist, CALCULATE ( [Complaints] ) )

Latest summary =
VAR wk = MAX ( WeeklySummary[week_start] )
RETURN CALCULATE ( SELECTEDVALUE ( WeeklySummary[summary] ), WeeklySummary[week_start] = wk )

Latest summary method =
VAR wk = MAX ( WeeklySummary[week_start] )
RETURN CALCULATE ( SELECTEDVALUE ( WeeklySummary[method] ), WeeklySummary[week_start] = wk )

-- Pipeline health
Last successful daily run =
CALCULATE (
    MAX ( PipelineRuns[ended_at] ),
    PipelineRuns[dag_id] = "daily_complaints",
    PipelineRuns[status] = "success"
)

Hours since last success = DATEDIFF ( [Last successful daily run], UTCNOW (), HOUR )

Freshness status = IF ( [Hours since last success] <= 48, "OK", "STALE" )

DQ failures (7d) =
CALCULATE (
    COUNTROWS ( DQResults ),
    DQResults[status] = "fail",
    DQResults[checked_at] >= UTCNOW () - 7
)

DQ warnings (7d) =
CALCULATE (
    COUNTROWS ( DQResults ),
    DQResults[status] = "warn",
    DQResults[checked_at] >= UTCNOW () - 7
)

Rows quarantined (7d) =
CALCULATE ( COUNTROWS ( Quarantine ), Quarantine[quarantined_at] >= UTCNOW () - 7 )

Rows changed (last run) =
VAR last = [Last successful daily run]
RETURN CALCULATE ( SUM ( PipelineRuns[rows_changed] ), PipelineRuns[ended_at] = last )
```

## 5. Pages

### Page 1: Alert overview
**Purpose:** answer "what is new this week, and why was it flagged?"

| Area | Visual | Fields |
|---|---|---|
| Top banner | Text box (static) | "Complaint counts are not adjusted for company size. An alert is a prompt to investigate, not proof of wrongdoing." |
| Top row | 4 cards | `Alerts latest week`, `Volume alerts`, `Response alerts`, `Alerts 12w avg` |
| Left (2/3) | Table | `Alerts[week_start]`, `DimCompany[company]`, `DimProduct[product_group]`, `Alerts[alert_type]`, `Alerts[observed]`, `Alerts[expected]`, `Alerts[score]`, `Alerts[reason]` (wrap text on); sorted by `week_start` desc, then `score` desc |
| Right (1/3) | Card (multi-row) | `Latest summary`, with `Latest summary method` shown underneath as "written by: llm/template" |
| Bottom | Clustered column | Axis `DimWeek[week_start]` (last 26 weeks), values `Volume alerts` and `Response alerts` |
| Slicers | Dropdowns | `DimWeek[week_start]` (default: latest), `DimProduct[product_group]`, `Alerts[alert_type]` |

- **Drill-through:** right-click a company row → Company detail.
- **Formatting:** colour by `alert_type` only. Do not colour by score: volume and response scores are on different scales and must not be compared.

### Page 2: Company detail (drill-through target)
**Purpose:** let a reader judge whether an alert reflects a real change.

| Area | Visual | Fields |
|---|---|---|
| Drill-through field | — | `DimCompany[company]` |
| Header | Card | Selected company name; `DimCompany[first_complaint_date]` |
| Main | Line chart | Axis `DimWeek[week_start]` (last 52 weeks); lines `Complaints` and `Complaints 26w median`; legend off. Add a constant line or shading for weeks where `week_is_complete = FALSE`, labelled "still being published". |
| Right | Line chart | `Company share of product %` over the same weeks. This shows whether the company is rising faster than its industry. |
| Middle | Small multiples: line | `Complaints` by `DimProduct[product_group]` |
| Bottom-left | Table | This company's `Alerts` rows with `reason` |
| Bottom-right | 3 cards | `Untimely %`, `In progress %`, `Relief %` for the selected period |

Weeks that are not yet complete must stay visible but greyed. Hiding them would hide the publication delay. Treating them as final would show a fake drop.

### Page 3: Pipeline health
**Purpose:** a maintainer checks this before trusting the other two pages.

| Area | Visual | Fields |
|---|---|---|
| Top row | 4 cards | `Freshness status` (red if STALE), `Hours since last success`, `DQ failures (7d)`, `Rows quarantined (7d)` |
| Middle-left | Table | `PipelineRuns`: `logical_date`, `dag_id`, `status`, `rows_in`, `rows_new`, `rows_changed`, `rows_quarantined`, `started_at`, `ended_at` (last 30 runs) |
| Middle-right | Column chart | `rows_changed` by `logical_date`. This shows how much of the 90-day window changes each day. |
| Bottom-left | Matrix | Rows `DQResults[rule_id]`; columns `DQResults[checked_at]` (date); values: latest `status`, conditionally coloured: fail red, warn amber, pass grey |
| Bottom-right | Bar | `Quarantine[reason]` by count, last 7 days |

## 6. Interview notes

- **Why Import and not DirectQuery?** Cost and control. DirectQuery turns every slicer click into a billed BigQuery job. The aggregates are small, so Import keeps the free tier safe.
- **Why no `fact_complaint` in the model?** No visual needs complaint-level rows. Leaving it out keeps the model small and avoids a 20M-row refresh.
- **Why a separate `DimWeek`?** A relationship needs a unique key on the one side. `dim_date` has 7 rows per week.
