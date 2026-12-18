-- Two governance pieces worth showing separately, because they usually get
-- skipped until an audit asks for them.

-- 1. Column mask on customer_id. Support needs to join on it; most people
--    querying silver don't need to read it. A deterministic hash keeps
--    joins working without handing out the real identifier.
CREATE OR REPLACE FUNCTION dev.silver.mask_customer_id(customer_id STRING)
RETURN CASE
  WHEN is_account_group_member('data-engineering') THEN customer_id
  ELSE sha2(customer_id, 256)
END;

-- ALTER TABLE dev.silver.orders ALTER COLUMN customer_id
--   SET MASK dev.silver.mask_customer_id;

-- 2. Row filter by channel, for teams that should only see their own part
--    of the business. Doing this in the table beats doing it in every BI
--    tool and hoping they all agree.
CREATE OR REPLACE FUNCTION dev.gold.channel_access(channel STRING)
RETURN is_account_group_member('data-engineering')
    OR is_account_group_member(concat('analytics-', channel));

-- ALTER TABLE dev.gold.daily_revenue SET ROW FILTER dev.gold.channel_access ON (channel);

-- Both are left commented out here. Masks and row filters interact with
-- whatever groups a workspace actually has, and applying them blind is a
-- good way to lock yourself out of your own table. Ask me how I know.
