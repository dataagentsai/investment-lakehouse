"""Silver and gold logic. Plain DataFrame in, DataFrame out, so it runs on a laptop too."""
import json

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType


def isin_ok(isin):
    """ISIN check digit: letters become numbers, then the Luhn test."""
    if not isin or len(isin) != 12 or not (isin.isascii() and isin.isalnum() and isin[:2].isalpha() and isin[-1].isdigit()):
        return False
    digits = "".join(str(int(c, 36)) for c in isin.upper())
    total = 0
    for i, c in enumerate(reversed(digits)):
        n = int(c) * (2 if i % 2 else 1)
        total += n // 10 + n % 10
    return total % 10 == 0


isin_udf = F.udf(isin_ok, BooleanType())

def load_feeds(path):
    """The metadata that drives everything: one entry per feed in config/feeds.json."""
    with open(path) as f:
        return {feed["name"]: feed for feed in json.load(f)}


def _exceptions(df, feed, keys, rule):
    return df.select(F.lit(feed).alias("feed"), F.concat_ws("|", *keys).alias("record_key"), "as_of_date",
                     (F.lit(rule) if isinstance(rule, str) else rule).alias("rule"))


def check(bronze, cfg):
    """Return (good rows, exceptions) for one feed, as its metadata describes it.

    1. The same key twice in one file is a duplicate.
    2. Only the newest version of each key is checked, so a corrected file closes the exception.
    3. Every rule that fails is recorded. A row with any failure does not move on.
    """
    feed, keys = cfg["name"], cfg["keys"]
    once = Window.partitionBy(*keys, "as_of_date", "_file").orderBy(*[c for c in bronze.columns if not c.startswith("_")])
    numbered = bronze.withColumn("_n", F.row_number().over(once))
    duplicates = _exceptions(numbered.filter("_n > 1"), feed, keys, "duplicate")

    newest = Window.partitionBy(*keys).orderBy(F.desc("as_of_date"), F.desc("_file"))
    latest = numbered.filter("_n = 1").withColumn("_r", F.row_number().over(newest)).filter("_r = 1").drop("_n", "_r")

    failed = [F.when(~F.coalesce(F.expr(r["must_be_true"]), F.lit(False)), F.lit(r["name"])) for r in cfg["rules"]]
    if "isin_column" in cfg:
        failed.append(F.when(~isin_udf(cfg["isin_column"]), F.lit("bad_isin")))
    flagged = latest.withColumn("_failed", F.array_compact(F.array(*failed)))

    good = flagged.filter(F.size("_failed") == 0).drop("_failed")
    bad = _exceptions(flagged.withColumn("_rule", F.explode("_failed")), feed, keys, F.col("_rule"))
    return good, duplicates.unionByName(bad)


def golden_securities(vendor_a, vendor_b):
    """One row per security. Vendor A wins; vendor B fills the gaps."""
    a, b = vendor_a.alias("a"), vendor_b.alias("b")
    joined = a.join(b, F.col("a.isin") == F.col("b.isin"), "full_outer")

    def pick(col):
        if col in vendor_b.columns:
            return F.coalesce(f"a.{col}", f"b.{col}").alias(col)
        return F.col(f"a.{col}").alias(col)

    cols = ["isin", "name", "asset_class", "currency", "coupon", "maturity_date", "sector", "rating"]
    return joined.select(*[pick(c) for c in cols])


def positions_with_value(positions, securities, accounts, prices):
    """Link positions to security, account and price. Return (rows, exceptions)."""
    linked = (positions.select("as_of_date", "account_id", "isin", F.expr("try_cast(quantity as double)").alias("quantity"))
              .join(securities.withColumn("_has_security", F.lit(True)), "isin", "left")
              .join(accounts.select("account_id", "account_name", "product"), "account_id", "left")
              .join(prices.select("isin", "as_of_date", F.expr("try_cast(price as double)").alias("price")),
                    ["isin", "as_of_date"], "left"))
    missing = [("unknown_security", F.col("_has_security").isNull()),
               ("unknown_account", F.col("account_name").isNull()),
               ("no_price", F.col("price").isNull())]
    linked = linked.withColumn("_failed", F.array_compact(F.array(*[F.when(c, F.lit(n)) for n, c in missing])))
    bad = _exceptions(linked.withColumn("_rule", F.explode("_failed")), "positions",
                      ["account_id", "isin", "as_of_date"], F.col("_rule"))
    return add_analytics(linked.filter(F.size("_failed") == 0).drop("_failed", "_has_security")), bad


def add_analytics(df):
    """Market value, yield and duration.

    Bond prices are per 100 of face value. Yield to maturity uses the common
    shortcut formula, and duration assumes one coupon a year: good for learning,
    not for trading.
    """
    bond = "asset_class = 'BOND'"
    return (df
            .withColumn("market_value", F.expr(f"round(quantity * price / if({bond}, 100, 1), 2)"))
            .withColumn("_n", F.expr(f"if({bond}, datediff(try_cast(maturity_date as date), try_cast(as_of_date as date)) / 365.25, null)"))
            .withColumn("_c", F.expr("try_cast(coupon as double) / 100"))
            .withColumn("_y", F.expr("if(_n > 0, (_c + (100 - price) / 100 / _n) / ((100 + price) / 200), null)"))
            .withColumn("yield_pct", F.expr("round(_y * 100, 3)"))
            .withColumn("modified_duration", F.expr(
                "if(_y > 0, round(((1 + _y) / _y - (1 + _y + _n * (_c - _y)) / (_c * (pow(1 + _y, _n) - 1) + _y)) / (1 + _y), 3), null)"))
            .drop("_n", "_c", "_y"))


def scorecard(bronze, exceptions, cfg):
    """Completeness: filled key fields. Accuracy: records with no exception."""
    feed, keys = cfg["name"], cfg["keys"]
    rows = bronze.count()
    filled = bronze.select(*[F.count(k).alias(k) for k in keys]).first()
    failed = exceptions.filter(F.col("feed") == feed).select("record_key", "as_of_date").distinct().count()
    return (feed, rows, failed,
            round(100 * sum(filled) / (rows * len(keys)), 1) if rows else 0.0,
            round(100 * (rows - failed) / rows, 1) if rows else 0.0)


def profile(df, feed):
    """Data profiling: per column, how many rows are empty and how many values are distinct."""
    cols = [c for c in df.columns if not c.startswith("_")]
    stats = df.agg(F.count(F.lit(1)).alias("rows"),
                   *[F.count(c).alias(f"f{i}") for i, c in enumerate(cols)],
                   *[F.countDistinct(c).alias(f"d{i}") for i, c in enumerate(cols)]).first()
    return [(feed, c, stats["rows"], stats["rows"] - stats[f"f{i}"], stats[f"d{i}"]) for i, c in enumerate(cols)]
