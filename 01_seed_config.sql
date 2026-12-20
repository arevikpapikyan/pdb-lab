-- Databricks notebook source
-- Add PDB IDs to the config table.
-- MERGE only inserts IDs that aren't there yet, so re-running it creates no duplicates.
MERGE INTO pdb_lab.control.config_pdb_actualizer AS t
USING (
  SELECT upper(entry_id) AS entry_id
  FROM VALUES ('4HHB'), ('3J3Q') AS v(entry_id)
) AS s
ON t.entry_id = s.entry_id
WHEN NOT MATCHED THEN
  INSERT (entry_id, is_active, added_by, added_at)
  VALUES (s.entry_id, true, current_user(), current_timestamp());

-- COMMAND ----------

SELECT * FROM pdb_lab.control.config_pdb_actualizer ORDER BY entry_id;

-- COMMAND ----------

ALTER TABLE pdb_lab.control.register_pdb_actualizer ADD COLUMNS (etag STRING, data_hash STRING);

-- COMMAND ----------

DESCRIBE pdb_lab.control.register_pdb_actualizer;

-- COMMAND ----------


