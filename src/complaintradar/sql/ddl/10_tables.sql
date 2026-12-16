-- ---------- raw: append-only, only new or changed rows ----------
CREATE TABLE IF NOT EXISTS `${raw}.complaints` (
  complaint_id STRING NOT NULL,
  date_received STRING,            -- as published: bulk = date, API = UTC timestamp
  product STRING,
  sub_product STRING,
  issue STRING,
  sub_issue STRING,
  company_public_response STRING,
  company STRING,
  state STRING,
  zip_code STRING,
  tags STRING,
  submitted_via STRING,
  date_sent_to_company STRING,
  company_response STRING,
  timely STRING,
  source STRING NOT NULL,          -- 'bulk' | 'api'
  batch_id STRING NOT NULL,
  loaded_at TIMESTAMP NOT NULL,
  row_hash INT64 NOT NULL          -- FARM_FINGERPRINT of normalised business columns
)
PARTITION BY DATE(loaded_at)
CLUSTER BY complaint_id;

-- ---------- staging: typed, deduplicated latest state, seed-mapped names ----------
CREATE TABLE IF NOT EXISTS `${staging}.complaints` (
  complaint_id INT64 NOT NULL,
  date_received DATE NOT NULL,     -- UTC date (Phase 1: bulk file uses the UTC date)
  date_sent DATE,
  product_raw STRING,
  sub_product STRING,
  product_group STRING,
  product_id INT64,
  issue STRING,
  sub_issue STRING,
  company_raw STRING,
  company STRING,
  company_id INT64,
  state STRING,
  zip_code STRING,
  submitted_via STRING,
  company_response STRING,
  company_public_response STRING,
  timely BOOL,
  tag_older_american BOOL,
  tag_servicemember BOOL,
  has_date_anomaly BOOL,           -- date_sent < date_received (0.035% in source; kept, flagged)
  row_hash INT64 NOT NULL,
  first_seen_at TIMESTAMP NOT NULL,
  last_changed_at TIMESTAMP NOT NULL,
  is_removed BOOL NOT NULL
)
PARTITION BY DATE_TRUNC(date_received, MONTH)
CLUSTER BY company_id, product_id, complaint_id;

CREATE TABLE IF NOT EXISTS `${staging}.seed_product_map` (
  product STRING, sub_product STRING, product_group STRING, note STRING
);
CREATE TABLE IF NOT EXISTS `${staging}.seed_company_name_map` (
  company_raw STRING, company STRING, note STRING
);

-- ---------- marts ----------
CREATE TABLE IF NOT EXISTS `${marts}.fact_complaint` (
  complaint_id INT64 NOT NULL,
  date_received DATE NOT NULL,
  date_sent DATE,
  days_to_sent INT64,
  company_id INT64,
  product_id INT64,
  sub_product STRING,
  issue STRING,
  sub_issue STRING,
  state STRING,
  zip_code STRING,
  submitted_via STRING,
  company_response STRING,
  company_public_response STRING,
  timely BOOL,
  is_closed BOOL,
  relief_type STRING,              -- monetary | non-monetary | relief | none | open
  tag_older_american BOOL,
  tag_servicemember BOOL,
  has_date_anomaly BOOL,
  first_seen_at TIMESTAMP,
  last_changed_at TIMESTAMP
)
PARTITION BY DATE_TRUNC(date_received, MONTH)   -- ~181 partitions; daily would exceed 4,000/job in backfill
CLUSTER BY company_id, product_id;

CREATE TABLE IF NOT EXISTS `${marts}.complaint_status_history` (
  complaint_id INT64 NOT NULL,
  company_response STRING,
  company_public_response STRING,
  timely BOOL,
  valid_from TIMESTAMP NOT NULL,   -- load time the state was first seen
  valid_to TIMESTAMP,              -- NULL = current
  is_current BOOL NOT NULL,
  batch_id STRING NOT NULL
)
CLUSTER BY complaint_id;

CREATE TABLE IF NOT EXISTS `${marts}.agg_company_product_week` (
  week_start DATE NOT NULL,        -- ISO week (Monday) of UTC received date
  company_id INT64 NOT NULL,
  product_id INT64 NOT NULL,
  n_complaints INT64,
  n_untimely INT64,
  n_in_progress INT64,
  n_relief INT64,
  is_complete BOOL,                -- week ended >= completeness_lag_days before computed_at
  computed_at TIMESTAMP
)
PARTITION BY DATE_TRUNC(week_start, YEAR)
CLUSTER BY company_id, product_id;

CREATE TABLE IF NOT EXISTS `${marts}.agg_product_week` (
  week_start DATE NOT NULL,
  product_id INT64 NOT NULL,
  n_complaints INT64,
  is_complete BOOL,
  computed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS `${marts}.agg_response_cohort_week` (
  cohort_week DATE NOT NULL,       -- ISO week of date_sent
  company_id INT64 NOT NULL,
  product_id INT64 NOT NULL,
  age_days INT64 NOT NULL,
  n_observable INT64,              -- complaints whose state at that age was actually observed
  n_open_at_age INT64,
  computed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS `${marts}.fact_alert` (
  alert_id INT64 NOT NULL,         -- FARM_FINGERPRINT(week|company|product|type|model_version): re-runs upsert
  week_start DATE NOT NULL,
  company_id INT64,
  product_id INT64,
  company STRING,
  product_group STRING,
  alert_type STRING NOT NULL,      -- volume | response
  observed FLOAT64,
  baseline_median FLOAT64,
  baseline_mad FLOAT64,
  expected FLOAT64,
  product_trend_ratio FLOAT64,
  score FLOAT64,
  reason STRING NOT NULL,
  model_version STRING NOT NULL,
  params JSON,
  created_at TIMESTAMP NOT NULL
)
CLUSTER BY week_start, company_id;

CREATE TABLE IF NOT EXISTS `${marts}.weekly_summary` (
  week_start DATE NOT NULL,
  method STRING NOT NULL,          -- llm | template
  summary STRING NOT NULL,
  created_at TIMESTAMP NOT NULL
);

-- ---------- ops ----------
CREATE TABLE IF NOT EXISTS `${ops}.pipeline_runs` (
  run_id STRING, dag_id STRING, task_id STRING, logical_date DATE, batch_id STRING, status STRING,
  rows_in INT64, rows_new INT64, rows_changed INT64, rows_quarantined INT64, bytes_billed INT64,
  details JSON, started_at TIMESTAMP, ended_at TIMESTAMP
)
PARTITION BY DATE(started_at);

CREATE TABLE IF NOT EXISTS `${ops}.dq_results` (
  run_id STRING, rule_id STRING, table_name STRING, rule_type STRING, severity STRING,
  status STRING, observed FLOAT64, threshold FLOAT64, message STRING, checked_at TIMESTAMP
)
PARTITION BY DATE(checked_at);

CREATE TABLE IF NOT EXISTS `${ops}.quarantined_rows` (
  batch_id STRING, complaint_id STRING, raw_record JSON, reason STRING, quarantined_at TIMESTAMP
)
PARTITION BY DATE(quarantined_at);

CREATE TABLE IF NOT EXISTS `${ops}.backfill_progress` (
  month DATE, batch_id STRING, rows_in INT64, rows_new INT64, rows_changed INT64, loaded_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS `${ops}.arrival_snapshots` (
  as_of_date DATE, date_received DATE, product_id INT64, n INT64
)
PARTITION BY as_of_date;
