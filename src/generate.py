"""Plays the outside world: two data vendors, an account system and a custodian.

Everything is made up. A few rows are broken on purpose so the checks have
something to catch. Day 2 sends the corrections.
"""
import csv
import os

DAYS = {1: "2026-03-02", 2: "2026-03-03"}

# isin, name, asset_class, currency, coupon, issue_date, maturity_date, sector, rating
BONDS_AND_SHARES = [
    ("US0378331005", "Apple share", "EQUITY", "USD", "", "", "", "Technology", ""),
    ("US5949181045", "Microsoft share", "EQUITY", "USD", "", "", "", "Technology", ""),
    ("XS0000000108", "Harbour 5% 2031", "BOND", "USD", "5.0", "2021-03-02", "2031-03-02", "Transport", "BBB"),
    ("XS0000000207", "Northwind 3% 2029", "BOND", "EUR", "3.0", "2022-03-02", "2029-03-02", "Energy", "A"),
]


def feeds(day):
    d = DAYS[day]
    fixed = day == 2
    a = [dict(zip(("isin", "name", "asset_class", "currency", "coupon", "issue_date", "maturity_date", "sector", "rating"), r))
         for r in BONDS_AND_SHARES]
    a[3]["rating"] = ""  # vendor A has no rating here; vendor B fills the gap
    a.append({**a[0], "isin": "US0378331009", "name": "Bad check digit"})
    a.append({**a[2], "isin": "XS0000000306", "name": "Ends before it starts",
              "maturity_date": "2031-03-02" if fixed else "2020-01-01"})
    b = [{"isin": r["isin"], "sector": r["sector"], "rating": "A-" if r["asset_class"] == "BOND" else "",
          "name": r["name"].upper(), "asset_class": r["asset_class"], "currency": r["currency"]} for r in a[:4]]
    prices = [{"isin": "US0378331005", "price": "200.00"}, {"isin": "US5949181045", "price": "400.00"},
              {"isin": "XS0000000108", "price": "98.50"}, {"isin": "XS0000000207", "price": "101.00" if fixed else "-101.00"}]
    accounts = [{"account_id": "ACC1", "account_name": "Growth fund", "product": "Mutual fund"},
                {"account_id": "ACC2", "account_name": "Income fund", "product": "Pension"}]
    positions = [{"account_id": "ACC1", "isin": "US0378331005", "quantity": "100"},
                 {"account_id": "ACC1", "isin": "XS0000000108", "quantity": "50000"},
                 {"account_id": "ACC2", "isin": "XS0000000207", "quantity": "20000"},
                 {"account_id": "ACC2", "isin": "US5949181045", "quantity": "10"},
                 {"account_id": "ACC2", "isin": "US5949181045", "quantity": "10"},  # sent twice
                 {"account_id": "ACC1" if fixed else "ACC9", "isin": "US5949181045", "quantity": "5"}]
    out = {"vendor_a": a, "vendor_b": b, "prices": prices, "accounts": accounts, "positions": positions}
    return {name: [{"as_of_date": d, **row} for row in rows] for name, rows in out.items()}


def write(root, day):
    """Drop one day of files: <root>/<feed>/<feed>_<date>.csv"""
    for name, rows in feeds(day).items():
        os.makedirs(f"{root}/{name}", exist_ok=True)
        with open(f"{root}/{name}/{name}_{DAYS[day]}.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
