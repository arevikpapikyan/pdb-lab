-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS pdb_lab.bronze
COMMENT 'Raw data from wwPDB';

CREATE SCHEMA IF NOT EXISTS pdb_lab.silver
COMMENT 'Cleaned, processed data';

CREATE SCHEMA IF NOT EXISTS pdb_lab.control
COMMENT 'Pipeline settings and logs';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS pdb_lab.control.config_pdb_actualizer (
  entry_id STRING NOT NULL COMMENT '4-character PDB ID, e.g. 4HHB',
  is_active BOOLEAN COMMENT 'false = skip this ID',
  added_by STRING,
  added_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS pdb_lab.control.history_pdb_actualizer (
  run_id STRING NOT NULL COMMENT 'Unique ID of the run',
  user_name STRING COMMENT 'Who started it',
  trigger_type STRING COMMENT 'SCHEDULED or MANUAL',
  input_ids ARRAY<STRING> COMMENT 'IDs processed in this run',
  start_time TIMESTAMP,
  end_time TIMESTAMP,
  status STRING COMMENT 'RUNNING, SUCCESS or FAILED',
  error_message STRING
);

CREATE TABLE IF NOT EXISTS pdb_lab.control.register_pdb_actualizer (
  entry_id STRING NOT NULL,
  actualized_at TIMESTAMP
);
