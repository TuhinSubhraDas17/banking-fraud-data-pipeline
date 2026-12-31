from datetime import date, datetime

from spark.jobs.gold import (
    build_dim_account,
    build_dim_currency,
    build_dim_date,
    build_fct_transactions,
    run_checks,
)

SILVER_SCHEMA = (
    "transaction_id string, event_date date, event_ts timestamp, step int, txn_type string, "
    "account_orig string, account_dest string, amount double, source_currency string, "
    "eur_to_ccy double, amount_eur double, fx_is_filled boolean, fx_source_date date, "
    "old_balance_orig double, new_balance_orig double, old_balance_dest double, "
    "new_balance_dest double, is_fraud int, is_flagged_fraud int, "
    "dq_soft_flags array<string>, ingest_date string"
)


def silver_row(txn_id, orig, dest, amount_eur, fraud=0, flags=None, day=date(2026, 1, 2)):
    return (
        txn_id, day, datetime(day.year, day.month, day.day, 10, 0, 0), 5, "TRANSFER",
        orig, dest, amount_eur * 1.175, "USD", 1.175, amount_eur, False, day,
        500.0, 400.0, 50.0, 150.0, fraud, 0, flags or [], "2026-12-21",
    )


def make_silver(spark, rows):
    return spark.createDataFrame(rows, SILVER_SCHEMA)


def _tables(spark, rows):
    silver = make_silver(spark, rows)
    fct = build_fct_transactions(silver)
    return (
        silver,
        fct,
        build_dim_account(fct),
        build_dim_date(spark, date(2026, 1, 2), date(2026, 1, 2)),
        build_dim_currency(spark),
    )


def test_soft_flags_become_boolean_columns(spark):
    silver = make_silver(spark, [silver_row("t1", "C1", "M2", 10.0, flags=["orig_balance_floored"])])
    row = build_fct_transactions(silver).collect()[0]
    assert row.dq_orig_balance_floored is True
    assert row.dq_zero_amount is False
    assert row.date_key == 20260102
    assert row.dest_account_type == "MERCHANT"
    assert row.is_fraud is False


def test_dim_account_totals_and_types(spark):
    silver = make_silver(
        spark,
        [
            silver_row("t1", "C1", "C2", 100.0, fraud=1),
            silver_row("t2", "C1", "M3", 50.0),
        ],
    )
    accounts = {r.account_id: r for r in build_dim_account(build_fct_transactions(silver)).collect()}
    assert len(accounts) == 3
    assert accounts["C1"].txn_count_sent == 2
    assert accounts["C1"].total_sent_eur == 150.0
    assert accounts["C1"].fraud_txn_count == 1
    assert accounts["C2"].txn_count_received == 1
    assert accounts["C2"].total_received_eur == 100.0
    assert accounts["M3"].account_type == "MERCHANT"
    assert accounts["M3"].is_ever_in_fraud is False


def test_dim_date_weekend_and_week_numbers(spark):
    days = {r.date: r for r in build_dim_date(spark, date(2026, 1, 1), date(2026, 1, 5)).collect()}
    assert len(days) == 5
    assert days[date(2026, 1, 1)].is_weekend is False
    assert days[date(2026, 1, 3)].is_weekend is True
    assert days[date(2026, 1, 3)].day_of_week == 6
    assert days[date(2026, 1, 3)].day_name == "Saturday"
    assert days[date(2026, 1, 5)].day_of_week == 1
    assert days[date(2026, 1, 5)].iso_week == 2
    assert days[date(2026, 1, 4)].is_weekend is True  # Sunday
    assert days[date(2026, 1, 2)].is_weekend is False  # Friday    


def test_checks_pass_on_consistent_data(spark):
    silver, fct, accounts, dates, currencies = _tables(
        spark, [silver_row("t1", "C1", "C2", 100.0), silver_row("t2", "C1", "M3", 50.0)]
    )
    results = run_checks(silver, fct, accounts, dates, currencies)
    assert all(passed for _, passed, _ in results)


def test_checks_fail_when_a_fact_row_is_lost(spark):
    silver, fct, accounts, dates, currencies = _tables(
        spark, [silver_row("t1", "C1", "C2", 100.0), silver_row("t2", "C1", "M3", 50.0)]
    )
    results = {name: passed for name, passed, _ in run_checks(silver, fct.limit(1), accounts, dates, currencies)}
    assert results["row_count_matches_silver"] is False