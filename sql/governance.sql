-- Unity Catalog governance for the invest catalog. Safe to run again.

-- 1. Say what things are, and who answers for them
COMMENT ON CATALOG invest IS 'Practice investment data platform. All data is made up.';
COMMENT ON SCHEMA invest.bronze IS 'Raw, as received. Engineers only.';
COMMENT ON SCHEMA invest.silver IS 'Checked rows and exceptions. Engineers and data stewards.';
COMMENT ON SCHEMA invest.gold IS 'Published for consumers. Read through views.';
COMMENT ON TABLE invest.gold.dim_security IS 'Golden copy: one row per ISIN. Owner: market data team.';
COMMENT ON TABLE invest.gold.fact_position IS 'One row per account, security and day. Owner: operations team.';

-- 2. Classify, so sensitive data can be found
ALTER TABLE invest.gold.dim_account SET TAGS ('domain' = 'client', 'classification' = 'confidential');
ALTER TABLE invest.gold.dim_account ALTER COLUMN account_id SET TAGS ('sensitive' = 'client_identifier');
ALTER TABLE invest.gold.dim_security SET TAGS ('domain' = 'securities', 'classification' = 'internal');
ALTER TABLE invest.gold.fact_position SET TAGS ('domain' = 'positions', 'classification' = 'confidential');

-- 3. Mask the client identifier: only data stewards see it
CREATE OR REPLACE VIEW invest.gold.v_positions AS
SELECT f.as_of_date,
       CASE WHEN is_account_group_member('data_stewards') THEN f.account_id ELSE '***' END AS account_id,
       a.account_name, s.name AS security, f.isin, s.currency, f.quantity, f.market_value
FROM invest.gold.fact_position f
JOIN invest.gold.dim_account a USING (account_id)
JOIN invest.gold.dim_security s USING (isin);

-- 4. Least privilege: consumers read views, never tables
REVOKE SELECT ON SCHEMA invest.gold FROM `account users`;
GRANT USE CATALOG ON CATALOG invest TO `account users`;
GRANT USE SCHEMA ON SCHEMA invest.gold TO `account users`;
GRANT SELECT ON TABLE invest.gold.v_positions TO `account users`;
GRANT SELECT ON TABLE invest.gold.mv_fund_value TO `account users`;
GRANT SELECT ON TABLE invest.gold.mv_sector_exposure TO `account users`;
GRANT SELECT ON TABLE invest.gold.mv_open_exceptions TO `account users`;
