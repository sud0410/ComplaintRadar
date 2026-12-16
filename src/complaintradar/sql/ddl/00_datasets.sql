-- One dataset per layer. Physical (compressed) storage billing: Phase 1 measured ~19 GB
-- logical vs a 10 GiB free tier. 48h time travel (the minimum) limits billed time-travel bytes.
CREATE SCHEMA IF NOT EXISTS `${raw}`
  OPTIONS (location = '${location}', storage_billing_model = 'PHYSICAL', max_time_travel_hours = 48);
CREATE SCHEMA IF NOT EXISTS `${staging}`
  OPTIONS (location = '${location}', storage_billing_model = 'PHYSICAL', max_time_travel_hours = 48);
CREATE SCHEMA IF NOT EXISTS `${marts}`
  OPTIONS (location = '${location}', storage_billing_model = 'PHYSICAL', max_time_travel_hours = 48);
CREATE SCHEMA IF NOT EXISTS `${ops}`
  OPTIONS (location = '${location}', storage_billing_model = 'PHYSICAL', max_time_travel_hours = 48);
