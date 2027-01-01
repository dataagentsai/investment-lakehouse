-- Reporting views for Power BI. Create once in the serverless SQL warehouse,
-- then run REFRESH MATERIALIZED VIEW <name> after each load.

CREATE OR REPLACE MATERIALIZED VIEW invest.gold.mv_fund_value AS
SELECT CAST(f.as_of_date AS DATE) AS as_of_date, a.account_name, a.product, s.currency,
       SUM(f.market_value) AS market_value, COUNT(*) AS holdings
FROM invest.gold.fact_position f
JOIN invest.gold.dim_account a USING (account_id)
JOIN invest.gold.dim_security s USING (isin)
GROUP BY ALL;

CREATE OR REPLACE MATERIALIZED VIEW invest.gold.mv_sector_exposure AS
SELECT CAST(f.as_of_date AS DATE) AS as_of_date, s.currency, s.sector, s.asset_class,
       SUM(f.market_value) AS market_value
FROM invest.gold.fact_position f
JOIN invest.gold.dim_security s USING (isin)
GROUP BY ALL;

CREATE OR REPLACE MATERIALIZED VIEW invest.gold.mv_open_exceptions AS
SELECT feed, rule, COUNT(*) AS open_items, CAST(MIN(as_of_date) AS DATE) AS oldest
FROM invest.silver.exceptions
GROUP BY feed, rule;
