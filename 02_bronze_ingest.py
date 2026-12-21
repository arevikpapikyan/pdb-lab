# Databricks notebook source
# MAGIC %md
# MAGIC Downloads the mmCIF file of each PDB entry and saves 5 sections of it into `bronze_*` Delta tables.
# MAGIC - IDs come from `control.config_pdb_actualizer` (active only). Spaces around an ID are removed.
# MAGIC - Values are kept as text, as in the source. Only `?` and `.` (mmCIF for "unknown" / "not applicable") become NULL.
# MAGIC - Skips the download if the file's ETag is the same as last time.
# MAGIC - Skips the rewrite if the downloaded data is the same as last time (compared by a hash).
# MAGIC - Otherwise replaces all rows of that ID, so nothing is duplicated.
# MAGIC - Saves the ETag, hash and date of each ID in `control.register_pdb_actualizer`.
# MAGIC - Needs the libraries from `requirements.txt` installed on the cluster.

# COMMAND ----------

import gzip
import hashlib
import json
import re
import time

import gemmi
import requests
from pyspark.sql.types import StringType, StructField, StructType
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Catalog to work in: passed by 04_run_pipeline, pdb_lab when the notebook is run alone
dbutils.widgets.text("catalog", "pdb_lab")
CATALOG = dbutils.widgets.get("catalog")
REGISTER = f"{CATALOG}.control.register_pdb_actualizer"
URL = "https://files.wwpdb.org/pub/pdb/data/structures/all/mmCIF/{}.cif.gz"

# Be gentle with wwPDB: one request at a time, a pause between IDs,
# and slow retries if the server is busy.
PAUSE_SECONDS = 2  # wait between two IDs
MAX_RETRIES = 5  # retry a failed request up to 5 times
BACKOFF_SECONDS = 5  # waits grow 5, 10, 20, 40 ... seconds between retries

session = requests.Session()
session.mount(
    "https://",
    HTTPAdapter(
        max_retries=Retry(
            total=MAX_RETRIES,
            backoff_factor=BACKOFF_SECONDS,
            status_forcelist=[429, 500, 502, 503, 504],  # "too many requests" and server errors
            respect_retry_after_header=True,  # if the server says "wait N seconds", wait
            allowed_methods=["GET", "HEAD"],
        )
    ),
)

# mmCIF category -> bronze table name
CATEGORIES = {
    "_entity.": "bronze_entity",
    "_pdbx_database_PDB_obs_spr.": "bronze_pdbx_database_pdb_obs_spr",
    "_entity_poly_seq.": "bronze_entity_poly_seq",
    "_chem_comp.": "bronze_chem_comp",
    "_exptl.": "bronze_exptl",
}

# COMMAND ----------

# Pick the IDs to process: all active IDs from the config table
rows = spark.sql(f"SELECT entry_id FROM {CATALOG}.control.config_pdb_actualizer WHERE is_active").collect()
entry_ids = sorted({r.entry_id.strip().upper() for r in rows})
bad = [x for x in entry_ids if not re.fullmatch(r"[0-9A-Z]{4}", x)]
if bad:
    raise ValueError(f"Invalid PDB IDs (must be 4 letters/digits): {bad}")
if not entry_ids:
    raise ValueError("No IDs to process")

# What we saved last time: ETag and hash per ID
saved = {r.entry_id: r for r in spark.table(REGISTER).collect()}

print("IDs to process:", entry_ids)

# COMMAND ----------

def get_etag(url):
    """Ask the server for the file's ETag without downloading the file (HTTP HEAD)."""
    resp = session.head(url, timeout=60)
    resp.raise_for_status()  # stops the notebook on 404, or when all retries failed
    return resp.headers.get("ETag")


def download_cif(url):
    """Download and unzip one mmCIF file, return its first data block."""
    resp = session.get(url, timeout=120)
    resp.raise_for_status()
    text = gzip.decompress(resp.content).decode("utf-8")
    return gemmi.cif.read_string(text).sole_block()


def clean(value):
    """mmCIF '?' and '.' mean no value -> None. Otherwise remove the quotes."""
    if value in ("?", "."):
        return None
    return gemmi.cif.as_string(value)


def read_category(block, category):
    """Return (column names, list of rows) for one mmCIF category."""
    table = block.find_mmcif_category(category)
    if not table:  # category not present in this file
        return [], []
    columns = [tag[len(category):].lower() for tag in table.tags]
    rows = [[clean(row[i]) for i in range(len(columns))] for row in table]
    return columns, rows


def data_hash(sections):
    """Fingerprint of the 5 sections: the same data always gives the same hash."""
    return hashlib.sha256(json.dumps(sections, sort_keys=True).encode("utf-8")).hexdigest()

# COMMAND ----------

# Check the IDs one by one (never in parallel)
data = {cat: {"columns": [], "rows": []} for cat in CATEGORIES}
changed_ids = []  # IDs whose bronze rows must be rewritten
register_rows = []  # (entry_id, etag, data_hash) to save in the register

for i, entry_id in enumerate(entry_ids):
    if i > 0:
        time.sleep(PAUSE_SECONDS)
    url = URL.format(entry_id.lower())
    old = saved.get(entry_id)

    # 1. Same ETag as last time -> file not changed, skip the download
    etag = get_etag(url)
    if old and etag and old.etag == etag:
        register_rows.append((entry_id, old.etag, old.data_hash))
        print(f"{entry_id}: file not changed, skipped")
        continue

    # 2. Download and read the 5 sections
    block = download_cif(url)
    sections = {cat: read_category(block, cat) for cat in CATEGORIES}
    new_hash = data_hash(sections)
    register_rows.append((entry_id, etag, new_hash))

    # 3. Same hash as last time -> data not changed, skip the rewrite
    if old and old.data_hash == new_hash:
        print(f"{entry_id}: downloaded, data not changed, skipped")
        continue

    # 4. Data changed (or is new) -> collect the rows to write
    changed_ids.append(entry_id)
    for cat, (columns, rows) in sections.items():
        for col in columns:
            if col not in data[cat]["columns"]:
                data[cat]["columns"].append(col)
        for row in rows:
            data[cat]["rows"].append(dict(zip(columns, row), source_entry_id=entry_id, source_url=url))
    print(f"{entry_id}: downloaded, data changed")

print("IDs to rewrite:", changed_ids)

# COMMAND ----------

# Write each category to its bronze table, only for the changed IDs.
# replaceWhere swaps all rows of these IDs in one step.
if changed_ids:
    ids_sql = ", ".join(f"'{x}'" for x in changed_ids)
    for cat, table_name in CATEGORIES.items():
        full_name = f"{CATALOG}.bronze.{table_name}"
        columns = data[cat]["columns"]
        schema = StructType(
            [StructField(c, StringType()) for c in columns]
            + [
                StructField("source_entry_id", StringType()),
                StructField("source_url", StringType()),
            ]
        )
        rows = [
            [r.get(c) for c in columns] + [r["source_entry_id"], r["source_url"]]
            for r in data[cat]["rows"]
        ]
        df = spark.createDataFrame(rows, schema)

        if not spark.catalog.tableExists(full_name):
            if not rows:
                print(f"{table_name}: no data yet, table not created")
                continue
            df.write.saveAsTable(full_name)
        else:
            (
                df.write.mode("overwrite")
                .option("replaceWhere", f"source_entry_id IN ({ids_sql})")
                .option("mergeSchema", "true")
                .saveAsTable(full_name)
            )
        print(f"{table_name}: {len(rows)} rows")

# COMMAND ----------

# Save ETag, hash and date of actualization of every checked ID
schema = StructType(
    [
        StructField("entry_id", StringType()),
        StructField("etag", StringType()),
        StructField("data_hash", StringType()),
    ]
)
spark.createDataFrame(register_rows, schema).createOrReplaceTempView("new_register")
spark.sql(f"""
MERGE INTO {REGISTER} AS t
USING new_register AS s
ON t.entry_id = s.entry_id
WHEN MATCHED THEN
  UPDATE SET t.actualized_at = current_timestamp(), t.etag = s.etag, t.data_hash = s.data_hash
WHEN NOT MATCHED THEN
  INSERT (entry_id, actualized_at, etag, data_hash)
  VALUES (s.entry_id, current_timestamp(), s.etag, s.data_hash)
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG IDENTIFIER(:catalog);
# MAGIC SELECT 'bronze_entity' AS table_name, source_entry_id, count(*) AS row_count FROM bronze.bronze_entity GROUP BY ALL
# MAGIC UNION ALL SELECT 'bronze_entity_poly_seq', source_entry_id, count(*) FROM bronze.bronze_entity_poly_seq GROUP BY ALL
# MAGIC UNION ALL SELECT 'bronze_chem_comp', source_entry_id, count(*) FROM bronze.bronze_chem_comp GROUP BY ALL
# MAGIC UNION ALL SELECT 'bronze_pdbx_database_pdb_obs_spr', source_entry_id, count(*) FROM bronze.bronze_pdbx_database_pdb_obs_spr GROUP BY ALL
# MAGIC UNION ALL SELECT 'bronze_exptl', source_entry_id, count(*) FROM bronze.bronze_exptl GROUP BY ALL
# MAGIC ORDER BY table_name, source_entry_id
