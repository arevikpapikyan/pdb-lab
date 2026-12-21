# Databricks notebook source
# MAGIC %md
# MAGIC Runs the whole pipeline and logs each run in `control.history_pdb_actualizer`.
# MAGIC - Start the pipeline with this notebook, on demand or from the daily job.
# MAGIC - At the start, adds a row with status `RUNNING`: run ID, user, trigger type, input IDs and start time.
# MAGIC - Runs `02_bronze_ingest`, `02b_bronze_seqres`, then `03_silver`, in the catalog from the `catalog` widget (default `pdb_lab`).
# MAGIC - At the end, sets the end time and status `SUCCESS`, or `FAILED` with the failed step and a short error.
# MAGIC   The full error of a step is in that step's run, linked from this notebook's output.
# MAGIC - If a step fails, all changes of this run are rolled back: every bronze and silver table, the register
# MAGIC   and the source files table are restored to their Delta version from before the run,
# MAGIC   and tables created by the run are dropped.
# MAGIC   The history table is not rolled back, it keeps the log of the failed run.
# MAGIC - After a failure the error is raised again, so the run is shown as failed.
# MAGIC - Rows left `RUNNING` by an interrupted earlier run are set to `FAILED` at the start of the next run.
# MAGIC   So don't start two runs at the same time.

# COMMAND ----------

import re
import uuid

# Catalog to work in: passed by the job, pdb_lab when the notebook is run alone
dbutils.widgets.text("catalog", "pdb_lab")
CATALOG = dbutils.widgets.get("catalog")
HISTORY = f"{CATALOG}.control.history_pdb_actualizer"
REGISTER = f"{CATALOG}.control.register_pdb_actualizer"
SOURCE_FILES = f"{CATALOG}.control.source_files_pdb_actualizer"
STEPS = ["./02_bronze_ingest", "./02b_bronze_seqres", "./03_silver"]  # run in this order

# How the run was started. The daily job passes {{job.trigger.type}}:
# "periodic" for the scheduled run, other values (e.g. "onetime" for Run now) count as manual.
dbutils.widgets.text("trigger_type", "MANUAL")
trigger_type = "SCHEDULED" if dbutils.widgets.get("trigger_type").upper() in ("SCHEDULED", "PERIODIC") else "MANUAL"

# COMMAND ----------

# Rows still RUNNING are left over from runs that were interrupted (cancelled or cluster stopped).
# Only one run should work at a time, so mark them as FAILED.
spark.sql(f"""
UPDATE {HISTORY}
SET status = 'FAILED', error_message = 'Interrupted (cancelled or cluster stopped)'
WHERE status = 'RUNNING'
""")

# COMMAND ----------

def table_versions():
    """Current Delta version of every table the pipeline writes: all bronze and silver tables, the register and the source files."""
    tables = [REGISTER, SOURCE_FILES]
    for schema in ["bronze", "silver"]:
        rows = spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect()
        tables += [f"{CATALOG}.{schema}.{r.tableName}" for r in rows if not r.isTemporary]
    return {t: spark.sql(f"DESCRIBE HISTORY {t} LIMIT 1").first().version for t in tables}


def rollback(versions_before):
    """Put every table back to its version from before the run. Drop tables the run created."""
    for table, version in table_versions().items():
        if table not in versions_before:
            spark.sql(f"DROP TABLE {table}")
            print(f"{table}: dropped (created by this run)")
        elif version != versions_before[table]:
            spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF {versions_before[table]}")
            print(f"{table}: restored to version {versions_before[table]}")


# Remember the table versions now, to be able to roll back if a step fails
versions_before = table_versions()

# COMMAND ----------

# Input of this run: the active IDs from the config table (the same IDs 02_bronze_ingest reads)
rows = spark.sql(f"SELECT entry_id FROM {CATALOG}.control.config_pdb_actualizer WHERE is_active").collect()
input_ids = sorted({r.entry_id.strip().upper() for r in rows})

run_id = str(uuid.uuid4())
spark.sql(
    f"""
    INSERT INTO {HISTORY} (run_id, user_name, trigger_type, input_ids, start_time, status)
    SELECT :run_id, current_user(), :trigger_type, filter(split(:ids, ','), x -> x != ''), current_timestamp(), 'RUNNING'
    """,
    args={"run_id": run_id, "trigger_type": trigger_type, "ids": ",".join(input_ids)},
)
print(f"Run {run_id} started, IDs: {input_ids}")

# COMMAND ----------

def finish(status, error_message=""):
    """Write the end time, status and error (if any) of this run."""
    spark.sql(
        f"""
        UPDATE {HISTORY}
        SET end_time = current_timestamp(), status = :status, error_message = nullif(:error_message, '')
        WHERE run_id = :run_id
        """,
        args={"run_id": run_id, "status": status, "error_message": error_message},
    )


def short_error(step, error):
    """Keep only the readable reason from the long Java error text of dbutils.notebook.run."""
    text = str(error)
    match = re.search(r"NotebookExecutionException: (?:FAILED: )?(.*)", text)
    reason = match.group(1) if match else text.strip().splitlines()[0]
    return f"{step} failed: {reason}"[:1000]


step = None
try:
    for step in STEPS:
        print(f"Running {step}")
        dbutils.notebook.run(step, 0, {"catalog": CATALOG})  # 0 = no time limit
except Exception as e:
    error_message = short_error(step, e)
    try:
        rollback(versions_before)
        error_message += " (changes rolled back)"
    except Exception as rollback_error:  # noqa: BLE001 - any rollback error must be logged
        error_message += f" (ROLLBACK FAILED: {str(rollback_error).strip().splitlines()[0]})"
    finish("FAILED", error_message[:1000])
    raise
finish("SUCCESS")
print(f"Run {run_id} finished")

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG IDENTIFIER(:catalog);
# MAGIC SELECT * FROM control.history_pdb_actualizer ORDER BY start_time DESC LIMIT 10
