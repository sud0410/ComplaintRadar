-- How full is each recent received date today? Repeated daily, this measures the
-- arrival curve that justifies completeness_lag_days (Phase 1 estimate: ~21 days).
-- Params: @run_date DATE
DELETE FROM `${ops}.arrival_snapshots` WHERE as_of_date = @run_date;
INSERT INTO `${ops}.arrival_snapshots` (as_of_date, date_received, product_id, n)
SELECT @run_date, date_received, product_id, COUNT(*)
FROM `${staging}.complaints`
WHERE date_received >= DATE_SUB(@run_date, INTERVAL 60 DAY) AND NOT is_removed
GROUP BY date_received, product_id;
