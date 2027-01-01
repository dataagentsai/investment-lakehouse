"""Table-driven tests. Run: pytest -q"""
import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import generate  # noqa: E402
import pipeline as p  # noqa: E402

FEEDS = p.load_feeds(os.path.join(os.path.dirname(__file__), "..", "config", "feeds.json"))


@pytest.fixture(scope="session")
def spark():
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["PYTHONPATH"] = os.path.join(os.path.dirname(__file__), "..", "src")
    s = (SparkSession.builder.master("local[2]")
         .config("spark.sql.ansi.enabled", "true")  # Databricks serverless has ANSI on
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


@pytest.mark.parametrize("isin, ok", [
    ("US0378331005", True), ("US5949181045", True), ("XS0000000108", True),
    ("US0378331009", False), ("US037833100", False), ("120378331005", False), ("", False), (None, False),
])
def test_isin_check_digit(isin, ok):
    assert p.isin_ok(isin) is ok


GOOD = {"as_of_date": "2026-03-02", "isin": "XS0000000108", "name": "Bond", "asset_class": "BOND", "currency": "USD",
        "coupon": "5.0", "issue_date": "2021-03-02", "maturity_date": "2031-03-02", "sector": "x", "rating": "A", "_file": "f1"}


@pytest.mark.parametrize("change, rules", [
    ({}, []),
    ({"name": None}, ["missing_name"]),
    ({"asset_class": "CRYPTO"}, ["bad_asset_class"]),
    ({"currency": None}, ["bad_currency"]),
    ({"maturity_date": None}, ["bond_without_dates", "maturity_before_issue"]),
    ({"maturity_date": "not a date"}, ["maturity_before_issue"]),
    ({"isin": "XS0000000109"}, ["bad_isin"]),
])
def test_security_rules(spark, change, rules):
    row = {**GOOD, **change}
    df = spark.createDataFrame([tuple(row.values())], ", ".join(f"{c} string" for c in row))
    good, bad = p.check(df, FEEDS["vendor_a"])
    assert sorted(r.rule for r in bad.collect()) == rules
    assert good.count() == (0 if rules else 1)


def bronze(spark, feed, days):
    # an empty CSV field arrives as NULL, so do the same here
    rows = [{**{k: v or None for k, v in r.items()}, "_file": generate.DAYS[d]} for d in days for r in generate.feeds(d)[feed]]
    return spark.createDataFrame([tuple(r.values()) for r in rows], ", ".join(f"{c} string" for c in rows[0]))


def run(spark, days):
    good, exceptions = {}, []
    for feed, cfg in FEEDS.items():
        good[feed], bad = p.check(bronze(spark, feed, days), cfg)
        exceptions += [(r.feed, r.rule) for r in bad.collect()]
    master = p.golden_securities(good["vendor_a"], good["vendor_b"])
    rows, bad = p.positions_with_value(good["positions"], master, good["accounts"], good["prices"])
    exceptions += [(r.feed, r.rule) for r in bad.collect()]
    return master, rows, sorted(exceptions)


@pytest.mark.parametrize("days, expected", [
    ([1], [("positions", "duplicate"), ("positions", "no_price"), ("positions", "unknown_account"),
           ("prices", "bad_price"), ("vendor_a", "bad_isin"), ("vendor_a", "maturity_before_issue")]),
    # day 2 fixes reference data, so that exception closes. Daily data keeps yesterday's history.
    ([1, 2], [("positions", "duplicate"), ("positions", "duplicate"), ("positions", "no_price"),
              ("positions", "unknown_account"), ("prices", "bad_price"), ("vendor_a", "bad_isin")]),
])
def test_end_to_end_exceptions(spark, days, expected):
    assert run(spark, days)[2] == expected


@pytest.mark.parametrize("isin, column, value", [
    ("XS0000000207", "rating", "A-"),      # gap filled from vendor B
    ("XS0000000108", "rating", "BBB"),     # vendor A wins
    ("US0378331005", "name", "Apple share"),
])
def test_golden_copy(spark, isin, column, value):
    master = run(spark, [1])[0]
    assert master.filter(f"isin = '{isin}'").first()[column] == value


@pytest.mark.parametrize("isin, market_value, has_duration", [
    ("US0378331005", 20000.0, False),
    ("XS0000000108", 49250.0, True),
])
def test_derived_fields(spark, isin, market_value, has_duration):
    row = run(spark, [1])[1].filter(f"isin = '{isin}'").first()
    assert row.market_value == market_value
    assert (row.modified_duration is not None) is has_duration


@pytest.mark.parametrize("column, empty, distinct", [("isin", 0, 6), ("rating", 4, 1), ("coupon", 3, 2)])
def test_profile(spark, column, empty, distinct):
    result = {r[1]: r for r in p.profile(bronze(spark, "vendor_a", [1]), "vendor_a")}
    assert (result[column][3], result[column][4]) == (empty, distinct)
