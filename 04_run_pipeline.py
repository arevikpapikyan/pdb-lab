# Databricks notebook source
# MAGIC %md
# MAGIC Runs the whole pipeline and logs each run in `control.history_pdb_actualizer`.
# MAGIC - Start the pipeline with this notebook, on demand or from the daily job.
# MAGIC - At the start, adds a row with status `RUNNING`: run ID, user, trigger type, input IDs and start time.
# MAGIC - Runs `02_bronze_ingest`, then `03_silver`.
# MAGIC - At the end, sets the end time and status `SUCCESS`, or `FAILED` with the failed step and a short error.
# MAGIC   The full error of a step is in that step's run, linked from this notebook's output.
# MAGIC - If a step fails, the error is raised again, so the run is shown as failed.
# MAGIC - Rows left `RUNNING` by an interrupted earlier run are set to `FAILED` at the start of the next run.
# MAGIC   So don't start two runs at the same time.

# COMMAND ----------

import re
import uuid

CATALOG = "pdb_lab"
HISTORY = f"{CATALOG}.control.history_pdb_actualizer"
STEPS = ["./02_bronze_ingest", "./03_silver"]  # run in this order

# MANUAL when started by hand; the daily job will pass SCHEDULED
dbutils.widgets.dropdown("trigger_type", "MANUAL", ["MANUAL", "SCHEDULED"])
trigger_type = dbutils.widgets.get("trigger_type")

# COMMAND ----------

# Rows still RUNNING are left over from runs that were interrupted (cancelled or cluster stopped).
# Only one run should work at a time, so mark them as FAILED.
spark.sql(f"""
UPDATE {HISTORY}
SET status = 'FAILED', error_message = 'Interrupted (cancelled or cluster stopped)'
WHERE status = 'RUNNING'
""")

# COMMAND ----------

# Input of this run: the active IDs from the config table (the same IDs 02_bronze_ingest reads)
rows = spark.sql(f"SELECT entry_id FROM {CATALOG}.control.config_pdb_actualizer WHERE is_active").collect()
input_ids = sorted({r.entry_id.upper() for r in rows})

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
        dbutils.notebook.run(step, 0)  # 0 = no time limit
except Exception as e:
    finish("FAILED", short_error(step, e))
    raise
finish("SUCCESS")
print(f"Run {run_id} finished")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM pdb_lab.control.history_pdb_actualizer ORDER BY start_time DESC LIMIT 10
