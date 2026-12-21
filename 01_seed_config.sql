-- Databricks notebook source
-- Catalog to work in: passed by the job, pdb_lab when the notebook is run alone
CREATE WIDGET TEXT catalog DEFAULT 'pdb_lab';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- Add PDB IDs to the config table.
-- MERGE only inserts IDs that aren't there yet, so re-running it creates no duplicates.
MERGE INTO control.config_pdb_actualizer AS t
USING (
  SELECT upper(trim(entry_id)) AS entry_id
  FROM VALUES ('4HHB'), ('3J3Q') AS v(entry_id)
) AS s
ON t.entry_id = s.entry_id
WHEN NOT MATCHED THEN
  INSERT (entry_id, is_active, added_by, added_at)
  VALUES (s.entry_id, true, current_user(), current_timestamp());

-- COMMAND ----------

SELECT * FROM control.config_pdb_actualizer ORDER BY entry_id;
