CREATE ROLE IF NOT EXISTS capstone_loader;

CREATE USER IF NOT EXISTS capstone_svc
  TYPE = SERVICE DEFAULT_ROLE = capstone_loader DEFAULT_WAREHOUSE = learn_wh
  RSA_PUBLIC_KEY = '<paste the MIIB... line>';

GRANT ROLE capstone_loader TO USER capstone_svc;

GRANT USAGE ON WAREHOUSE learn_wh TO ROLE capstone_loader;

GRANT USAGE ON DATABASE capstone TO ROLE capstone_loader;

GRANT USAGE ON SCHEMA capstone.raw TO ROLE capstone_loader;

GRANT READ, WRITE ON STAGE capstone.raw.gold_stage TO ROLE capstone_loader;

GRANT SELECT, INSERT, TRUNCATE ON ALL TABLES IN SCHEMA capstone.raw TO ROLE capstone_loader;

GRANT DELETE ON ALL TABLES IN SCHEMA capstone.raw TO ROLE capstone_loader;

SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();


CREATE SCHEMA IF NOT EXISTS capstone.analytics;
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA capstone.analytics TO ROLE capstone_loader;

GRANT ROLE capstone_loader TO ROLE sysadmin;