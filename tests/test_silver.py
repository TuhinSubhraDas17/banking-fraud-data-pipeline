from datetime import date, datetime

from spark.jobs.silver import add_dq_flags, add_transaction_id, build_daily_fx, dedupe

DQ_SCHEMA = (
    "txn_type string, amount double, account_orig string, account_dest string, "
    "event_ts timestamp, old_balance_orig double, new_balance_orig double, "
    "old_balance_dest double, new_balance_dest double, eur_to_ccy double"
)
TS = datetime(2026, 1, 2, 10, 0, 0)


def _first(spark, row):
    return add_dq_flags(spark.createDataFrame([row], DQ_SCHEMA)).collect()[0]


def test_clean_transfer_has_no_flags(spark):
    r = _first(spark, ("TRANSFER", 100.0, "C1", "C2", TS, 500.0, 400.0, 50.0, 150.0, 1.1))
    assert r.dq_hard_failures == []
    assert r.dq_soft_flags == []


def test_orig_balance_mismatch_is_soft(spark):
    r = _first(spark, ("PAYMENT", 100.0, "C1", "M2", TS, 500.0, 450.0, 0.0, 0.0, 1.1))
    assert r.dq_hard_failures == []
    assert "orig_balance_mismatch" in r.dq_soft_flags


def test_invalid_type_is_hard_failure(spark):
    r = _first(spark, ("REFUND", 10.0, "C1", "C2", TS, 100.0, 90.0, 0.0, 10.0, 1.1))
    assert "invalid_txn_type" in r.dq_hard_failures


def test_negative_amount_is_hard_failure(spark):
    r = _first(spark, ("PAYMENT", -5.0, "C1", "M2", TS, 100.0, 105.0, 0.0, 0.0, 1.1))
    assert "invalid_amount" in r.dq_hard_failures


def test_zero_amount_is_soft_not_hard(spark):
    r = _first(spark, ("CASH_OUT", 0.0, "C1", "C2", TS, 0.0, 0.0, 0.0, 0.0, 1.1))
    assert r.dq_hard_failures == []
    assert "zero_amount" in r.dq_soft_flags


def test_missing_fx_rate_is_hard_failure(spark):
    r = _first(spark, ("PAYMENT", 10.0, "C1", "M2", TS, 100.0, 90.0, 0.0, 0.0, None))
    assert "missing_fx_rate" in r.dq_hard_failures


def test_dedupe_removes_exact_duplicates(spark):
    schema = (
        "step int, txn_type string, amount double, account_orig string, account_dest string, "
        "old_balance_orig double, new_balance_orig double, old_balance_dest double, new_balance_dest double"
    )
    rows = [(1, "PAYMENT", 10.0, "C1", "M1", 100.0, 90.0, 0.0, 0.0)] * 2 + [
        (2, "PAYMENT", 10.0, "C1", "M1", 90.0, 80.0, 0.0, 0.0)
    ]
    df = add_transaction_id(spark.createDataFrame(rows, schema))
    assert df.count() == 3
    assert dedupe(df).count() == 2


def test_fx_rates_are_forward_filled_over_weekend(spark):
    fx = spark.createDataFrame(
        [(date(2026, 1, 2), "USD", 1.10), (date(2026, 1, 5), "USD", 1.20)],
        "rate_date date, quote_currency string, rate double",
    )
    daily = build_daily_fx(spark, fx, "USD", date(2026, 1, 6))
    result = {r.fx_date: (r.eur_to_ccy, r.fx_is_filled) for r in daily.collect()}
    assert result[date(2026, 1, 3)] == (1.10, True)   # Saturday uses Friday's rate
    assert result[date(2026, 1, 4)] == (1.10, True)   # Sunday uses Friday's rate
    assert result[date(2026, 1, 5)] == (1.20, False)  # real rate, not filled
    assert result[date(2026, 1, 6)] == (1.20, True)   # no rate published yet


def test_floored_balance_is_flagged_separately(spark):
    # sender had 1658, sent 10076.72, simulator floored the new balance to 0
    r = _first(spark, ("PAYMENT", 10076.72, "C1", "M2", TS, 1658.0, 0.0, 0.0, 0.0, 1.1))
    assert r.dq_hard_failures == []
    assert "orig_balance_floored" in r.dq_soft_flags
    assert "orig_balance_mismatch" not in r.dq_soft_flags


def test_one_cent_rounding_difference_is_not_flagged(spark):
    r = _first(spark, ("TRANSFER", 100.0, "C1", "C2", TS, 500.0, 400.01, 50.0, 150.0, 1.1))
    assert r.dq_soft_flags == []