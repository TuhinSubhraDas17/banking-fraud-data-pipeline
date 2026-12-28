CREATE TABLE IF NOT EXISTS capstone.raw.dim_currency (
  currency_code VARCHAR,
  currency_name VARCHAR,
  is_reporting_currency BOOLEAN
);


CREATE TABLE IF NOT EXISTS capstone.raw.dim_date (
  date_key NUMBER, date DATE, year NUMBER, month NUMBER, month_name VARCHAR,
  day NUMBER, iso_week NUMBER, day_of_week NUMBER, day_name VARCHAR, is_weekend BOOLEAN
);

CREATE TABLE IF NOT EXISTS capstone.raw.dim_account (
  account_id VARCHAR, first_seen_ts TIMESTAMP_NTZ, last_seen_ts TIMESTAMP_NTZ,
  txn_count_sent NUMBER, txn_count_received NUMBER,
  total_sent_eur FLOAT, total_received_eur FLOAT,
  fraud_txn_count NUMBER, account_type VARCHAR, is_ever_in_fraud BOOLEAN
);



CREATE TABLE IF NOT EXISTS capstone.raw.fct_transactions (
  transaction_id VARCHAR, date_key NUMBER, event_date DATE, event_ts TIMESTAMP_NTZ,
  step NUMBER, txn_type VARCHAR, account_orig VARCHAR, account_dest VARCHAR,
  dest_account_type VARCHAR, amount FLOAT, source_currency VARCHAR, eur_to_ccy FLOAT,
  fx_source_date DATE, fx_is_filled BOOLEAN, amount_eur FLOAT,
  old_balance_orig FLOAT, new_balance_orig FLOAT, old_balance_dest FLOAT, new_balance_dest FLOAT,
  is_fraud BOOLEAN, is_flagged_fraud BOOLEAN,
  dq_zero_amount BOOLEAN, dq_orig_balance_floored BOOLEAN,
  dq_orig_balance_mismatch BOOLEAN, dq_dest_balance_mismatch BOOLEAN,
  ingest_date VARCHAR
);