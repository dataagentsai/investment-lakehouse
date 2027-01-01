-- Run these in the serverless SQL warehouse.

-- 1. Value of each fund per day, with its currency (never add different currencies together)
SELECT f.as_of_date, a.account_name, s.currency, SUM(f.market_value) AS market_value
FROM invest.gold.fact_position f
JOIN invest.gold.dim_account a USING (account_id)
JOIN invest.gold.dim_security s USING (isin)
GROUP BY ALL
ORDER BY ALL;

-- 2. Each sector's share of the latest day, per currency
SELECT s.currency, s.sector,
       ROUND(100 * SUM(f.market_value) / SUM(SUM(f.market_value)) OVER (PARTITION BY s.currency), 1) AS pct
FROM invest.gold.fact_position f
JOIN invest.gold.dim_security s USING (isin)
WHERE f.as_of_date = (SELECT MAX(as_of_date) FROM invest.gold.fact_position)
GROUP BY s.currency, s.sector;

-- 3. Daily exception review
SELECT feed, rule, COUNT(*) AS open_items, MIN(as_of_date) AS oldest
FROM invest.silver.exceptions
GROUP BY feed, rule
ORDER BY open_items DESC;

-- 4. Data profile
SELECT * FROM invest.meta.profile WHERE empty > 0;
