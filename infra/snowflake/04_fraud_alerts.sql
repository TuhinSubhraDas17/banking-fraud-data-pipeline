-- Fraud alerts: a stream sees new rows in fct_transactions, a task turns fraud rows into alerts.

-- 1. A separate place for alerts, so reloading RAW or rebuilding ANALYTICS never removes them
CREATE SCHEMA IF NOT EXISTS capstone.alerts;

CREATE TABLE IF NOT EXISTS capstone.alerts.fraud_alerts (
  transaction_id VARCHAR, event_ts TIMESTAMP_NTZ, txn_type VARCHAR,
  account_orig VARCHAR, account_dest VARCHAR, amount_eur FLOAT,
  alerted_at TIMESTAMP_LTZ
);

-- 2. The stream: remembers which rows were inserted since it was last used
CREATE STREAM IF NOT EXISTS capstone.alerts.fct_transactions_stream
  ON TABLE capstone.raw.fct_transactions
  APPEND_ONLY = TRUE;

-- 3. The task: no schedule, it starts when the stream has data
CREATE TASK IF NOT EXISTS capstone.alerts.create_fraud_alerts
  WAREHOUSE = learn_wh
  WHEN SYSTEM$STREAM_HAS_DATA('capstone.alerts.fct_transactions_stream')
AS
MERGE INTO capstone.alerts.fraud_alerts AS a
USING (
  SELECT transaction_id, event_ts, txn_type, account_orig, account_dest, amount_eur
  FROM capstone.alerts.fct_transactions_stream
  WHERE is_fraud
  -- two loads before one task run would show the same transaction twice, so keep one
  QUALIFY ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY event_ts) = 1
) AS s
ON a.transaction_id = s.transaction_id
WHEN NOT MATCHED THEN
  INSERT (transaction_id, event_ts, txn_type, account_orig, account_dest, amount_eur, alerted_at)
  VALUES (s.transaction_id, s.event_ts, s.txn_type, s.account_orig, s.account_dest, s.amount_eur, CURRENT_TIMESTAMP());

-- 4. New tasks start switched off
ALTER TASK capstone.alerts.create_fraud_alerts RESUME;
