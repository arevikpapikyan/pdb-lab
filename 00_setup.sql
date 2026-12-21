-- Databricks notebook source
-- Catalog to work in: passed by the job, pdb_lab when the notebook is run alone
CREATE WIDGET TEXT catalog DEFAULT 'pdb_lab';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Raw data from wwPDB';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Cleaned, processed data';

CREATE SCHEMA IF NOT EXISTS control
COMMENT 'Pipeline settings and logs';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS control.config_pdb_actualizer (
  entry_id STRING NOT NULL COMMENT '4-character PDB ID, e.g. 4HHB',
  is_active BOOLEAN COMMENT 'false = skip this ID',
  added_by STRING,
  added_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS control.history_pdb_actualizer (
  run_id STRING NOT NULL COMMENT 'Unique ID of the run',
  user_name STRING COMMENT 'Who started it',
  trigger_type STRING COMMENT 'SCHEDULED or MANUAL',
  input_ids ARRAY<STRING> COMMENT 'IDs processed in this run',
  start_time TIMESTAMP,
  end_time TIMESTAMP,
  status STRING COMMENT 'RUNNING, SUCCESS or FAILED',
  error_message STRING
);

CREATE TABLE IF NOT EXISTS control.register_pdb_actualizer (
  entry_id STRING NOT NULL,
  actualized_at TIMESTAMP,
  etag STRING COMMENT 'ETag of the mmCIF file at the last download',
  data_hash STRING COMMENT 'Fingerprint of the bronze data, to detect changes'
);

CREATE TABLE IF NOT EXISTS control.source_files_pdb_actualizer (
  file_name STRING NOT NULL COMMENT 'e.g. pdb_seqres.txt.gz',
  url STRING COMMENT 'Where the file is downloaded from',
  etag STRING COMMENT 'ETag of the file at the last download',
  downloaded_at TIMESTAMP
);
