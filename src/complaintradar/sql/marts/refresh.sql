-- Rebuild marts for everything received on/after @from_date (daily: start of the reload
-- window's month; backfill: 2011-12-01). Delete-and-insert of whole partitions inside a
-- transaction is idempotent: re-running a date gives the same tables, never duplicates.
-- Params: @from_date DATE, @run_date DATE, @completeness_lag_days INT64
BEGIN
  BEGIN TRANSACTION;

  DELETE FROM `${marts}.fact_complaint` WHERE date_received >= @from_date;
  INSERT INTO `${marts}.fact_complaint`
  SELECT
    complaint_id, date_received, date_sent, DATE_DIFF(date_sent, date_received, DAY) AS days_to_sent,
    company_id, product_id, sub_product, issue, sub_issue, state, zip_code, submitted_via,
    company_response, company_public_response, timely,
    company_response != 'In progress' AS is_closed,
    CASE company_response
      WHEN 'Closed with monetary relief' THEN 'monetary'
      WHEN 'Closed with non-monetary relief' THEN 'non-monetary'
      WHEN 'Closed with relief' THEN 'relief'
      WHEN 'In progress' THEN 'open'
      ELSE 'none' END AS relief_type,
    tag_older_american, tag_servicemember, has_date_anomaly, first_seen_at, last_changed_at
  FROM `${staging}.complaints`
  WHERE date_received >= @from_date AND NOT is_removed;

  DELETE FROM `${marts}.agg_company_product_week` WHERE week_start >= DATE_TRUNC(@from_date, ISOWEEK);
  INSERT INTO `${marts}.agg_company_product_week`
  SELECT
    DATE_TRUNC(date_received, ISOWEEK) AS week_start, company_id, product_id,
    COUNT(*) AS n_complaints,
    COUNTIF(NOT timely) AS n_untimely,
    COUNTIF(company_response = 'In progress') AS n_in_progress,
    COUNTIF(relief_type IN ('monetary', 'non-monetary', 'relief')) AS n_relief,
    DATE_ADD(DATE_TRUNC(date_received, ISOWEEK), INTERVAL 6 + @completeness_lag_days DAY) <= @run_date AS is_complete,
    CURRENT_TIMESTAMP() AS computed_at
  FROM `${marts}.fact_complaint`
  WHERE date_received >= DATE_TRUNC(@from_date, ISOWEEK)
  GROUP BY week_start, company_id, product_id, is_complete;

  DELETE FROM `${marts}.agg_product_week` WHERE week_start >= DATE_TRUNC(@from_date, ISOWEEK);
  INSERT INTO `${marts}.agg_product_week`
  SELECT week_start, product_id, SUM(n_complaints), LOGICAL_AND(is_complete), CURRENT_TIMESTAMP()
  FROM `${marts}.agg_company_product_week`
  WHERE week_start >= DATE_TRUNC(@from_date, ISOWEEK)
  GROUP BY week_start, product_id;

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;

-- Dimensions are small: full replace each run.
CREATE OR REPLACE TABLE `${marts}.dim_company`
CLUSTER BY company_id AS
SELECT company_id, ANY_VALUE(company) AS company, MIN(date_received) AS first_complaint_date,
       MAX(date_received) AS last_complaint_date, COUNT(*) AS lifetime_complaints
FROM `${staging}.complaints`
WHERE NOT is_removed
GROUP BY company_id;

CREATE OR REPLACE TABLE `${marts}.dim_product` AS
SELECT DISTINCT FARM_FINGERPRINT(product_group) AS product_id, product_group
FROM (SELECT product_group FROM `${staging}.seed_product_map` UNION DISTINCT SELECT 'Unmapped');

CREATE OR REPLACE TABLE `${marts}.dim_date` AS
SELECT d AS date, DATE_TRUNC(d, ISOWEEK) AS week_start, EXTRACT(ISOYEAR FROM d) AS iso_year,
       EXTRACT(ISOWEEK FROM d) AS iso_week, DATE_TRUNC(d, MONTH) AS month, EXTRACT(YEAR FROM d) AS year,
       DATE_ADD(DATE_TRUNC(d, ISOWEEK), INTERVAL 6 + @completeness_lag_days DAY) <= @run_date AS week_is_complete
FROM UNNEST(GENERATE_DATE_ARRAY('2011-11-28', @run_date)) AS d;
