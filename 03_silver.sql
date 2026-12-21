-- Databricks notebook source
-- MAGIC %md
-- MAGIC Builds the `silver_*` tables from the `bronze_*` tables.
-- MAGIC - Gives each column its real type (numbers, dates, true/false) instead of text.
-- MAGIC - A value that cannot be converted becomes NULL (try_cast), so a data error does not stop the pipeline.
-- MAGIC - Renames `source_entry_id` to `entry_id` and drops `source_url`.
-- MAGIC - `silver_pdb_seqres` keeps only the entries of `silver_entity` (the whole PDB is in bronze), with uppercase entry IDs.
-- MAGIC - Rebuilds each table fully from bronze, so silver always matches the bronze snapshot.
-- MAGIC - `CREATE OR REPLACE` swaps a table in one step and keeps its old versions (Delta history).

-- COMMAND ----------

-- Catalog to work in: passed by 04_run_pipeline, pdb_lab when the notebook is run alone
CREATE WIDGET TEXT catalog DEFAULT 'pdb_lab';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

CREATE OR REPLACE TABLE silver.silver_entity
COMMENT 'Entities (molecules) of each PDB entry, with the experiment methods of the entry'
AS WITH methods AS (
  -- One row per entry: all its experiment methods as a sorted list
  SELECT source_entry_id, array_sort(collect_set(method)) AS exptl_methods
  FROM bronze.bronze_exptl
  GROUP BY source_entry_id
)
SELECT
  e.source_entry_id AS entry_id,
  try_cast(e.id AS INT) AS entity_id,
  e.type,
  e.src_method,
  e.pdbx_description,
  try_cast(e.formula_weight AS DOUBLE) AS formula_weight,
  try_cast(e.pdbx_number_of_molecules AS INT) AS pdbx_number_of_molecules,
  e.pdbx_ec,
  e.pdbx_mutation,
  e.pdbx_fragment,
  e.details,
  m.exptl_methods
FROM bronze.bronze_entity AS e
LEFT JOIN methods AS m ON e.source_entry_id = m.source_entry_id;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver.silver_exptl
COMMENT 'Experiment method of each PDB entry'
AS SELECT
  source_entry_id AS entry_id,
  method,
  try_cast(crystals_number AS INT) AS crystals_number
FROM bronze.bronze_exptl;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver.silver_pdbx_database_pdb_obs_spr
COMMENT 'Replacements: which PDB entries replaced which'
AS SELECT
  source_entry_id AS entry_id,
  id,
  try_cast(`date` AS DATE) AS `date`,
  pdb_id,
  replace_pdb_id,
  details
FROM bronze.bronze_pdbx_database_pdb_obs_spr;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver.silver_entity_poly_seq
COMMENT 'Monomer sequence of each polymer entity'
AS SELECT
  source_entry_id AS entry_id,
  try_cast(entity_id AS INT) AS entity_id,
  try_cast(num AS INT) AS num,
  mon_id,
  lower(hetero) IN ('y', 'yes') AS hetero
FROM bronze.bronze_entity_poly_seq;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver.silver_chem_comp
COMMENT 'Chemical compounds used in each PDB entry'
AS SELECT
  source_entry_id AS entry_id,
  id,
  type,
  mon_nstd_flag,
  name,
  pdbx_synonyms,
  formula,
  try_cast(formula_weight AS DOUBLE) AS formula_weight
FROM bronze.bronze_chem_comp;

-- COMMAND ----------

CREATE OR REPLACE TABLE silver.silver_pdb_seqres
COMMENT 'Sequence (FASTA) of each chain of the PDB entries in silver_entity, from pdb_seqres.txt'
AS SELECT
  upper(s.entry_id) AS entry_id,
  s.chain_id,
  s.mol_type,
  try_cast(s.length AS INT) AS length,
  s.name,
  s.sequence
FROM bronze.bronze_pdb_seqres AS s
WHERE upper(s.entry_id) IN (SELECT entry_id FROM silver.silver_entity);

-- COMMAND ----------

-- Row counts per table and entry, to check the result
SELECT 'silver_entity' AS table_name, entry_id, count(*) AS row_count FROM silver.silver_entity GROUP BY ALL
UNION ALL SELECT 'silver_exptl', entry_id, count(*) FROM silver.silver_exptl GROUP BY ALL
UNION ALL SELECT 'silver_pdbx_database_pdb_obs_spr', entry_id, count(*) FROM silver.silver_pdbx_database_pdb_obs_spr GROUP BY ALL
UNION ALL SELECT 'silver_entity_poly_seq', entry_id, count(*) FROM silver.silver_entity_poly_seq GROUP BY ALL
UNION ALL SELECT 'silver_chem_comp', entry_id, count(*) FROM silver.silver_chem_comp GROUP BY ALL
UNION ALL SELECT 'silver_pdb_seqres', entry_id, count(*) FROM silver.silver_pdb_seqres GROUP BY ALL
ORDER BY table_name, entry_id
