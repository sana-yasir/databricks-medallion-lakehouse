-- Catalog layout I start from. One catalog per environment, schemas for the
-- layers. I've also seen one catalog per domain with environments as
-- schemas; that works until you want to promote code without rewriting
-- every table name, which is why I don't do it anymore.
--
-- Swap `dev` for `prod` and this is the same file. In a real workspace the
-- grants come from Terraform, not from someone pasting SQL at 5pm.

CREATE CATALOG IF NOT EXISTS dev;
CREATE SCHEMA IF NOT EXISTS dev.bronze COMMENT 'As received. No casting, no cleaning, nothing deleted.';
CREATE SCHEMA IF NOT EXISTS dev.silver COMMENT 'Typed, deduplicated, contract-checked. One row per business key.';
CREATE SCHEMA IF NOT EXISTS dev.gold   COMMENT 'Aggregates and marts. This is what BI is allowed to touch.';

-- Landing zone as a volume, so files aren't sitting in DBFS root where
-- nobody can say who owns them.
CREATE SCHEMA IF NOT EXISTS dev.raw;
CREATE VOLUME IF NOT EXISTS dev.raw.orders;

-- The pipeline runs as a service principal. People don't get write access
-- to silver or gold, including me. If a table needs a manual fix, the fix
-- goes through code so it survives the next run.
GRANT USE CATALOG ON CATALOG dev TO `data-engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA dev.silver TO `data-engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA dev.bronze TO `data-engineering`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA dev.bronze TO `sp-pipeline-orders`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA dev.silver TO `sp-pipeline-orders`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA dev.gold   TO `sp-pipeline-orders`;
GRANT READ VOLUME ON VOLUME dev.raw.orders TO `sp-pipeline-orders`;

-- Analysts get gold only. Every time I've left silver open "just in case",
-- a dashboard ended up built on a table I was about to refactor.
GRANT USE CATALOG ON CATALOG dev TO `analytics`;
GRANT USE SCHEMA, SELECT ON SCHEMA dev.gold TO `analytics`;

-- Tags are how lineage and cost questions get answered later. Cheap to add
-- now, miserable to backfill across a few hundred tables.
ALTER SCHEMA dev.gold SET TAGS ('layer' = 'gold', 'domain' = 'orders', 'owner' = 'data-platform');
