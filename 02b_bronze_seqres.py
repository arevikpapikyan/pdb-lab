# Databricks notebook source
# MAGIC %md
# MAGIC Downloads `pdb_seqres.txt.gz` (FASTA sequences of every chain in the PDB) and saves it into `bronze.bronze_pdb_seqres`.
# MAGIC - The whole file is kept, as in the source. Silver keeps only the entries from the config table.
# MAGIC - Skips the download if the file's ETag is the same as last time (saved in `control.source_files_pdb_actualizer`).
# MAGIC - Otherwise replaces the whole table with the new file, and saves the new ETag.
# MAGIC - One row per record of the file. The header `>{entry}_{chain} mol:{type} length:{n}  {name}` is split into columns,
# MAGIC   values are kept as text, as in the source (e.g. entry IDs are lowercase).
# MAGIC - Stops with an error if a header doesn't have this format: then the file format has changed and must be checked.

# COMMAND ----------

import gzip
import os
import re
import tempfile

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Catalog to work in: passed by 04_run_pipeline, pdb_lab when the notebook is run alone
dbutils.widgets.text("catalog", "pdb_lab")
CATALOG = dbutils.widgets.get("catalog")
SOURCE_FILES = f"{CATALOG}.control.source_files_pdb_actualizer"
TABLE = f"{CATALOG}.bronze.bronze_pdb_seqres"
FILE_NAME = "pdb_seqres.txt.gz"
URL = f"https://files.wwpdb.org/pub/pdb/derived_data/{FILE_NAME}"

# Be gentle with wwPDB: slow retries if the server is busy (same settings as 02_bronze_ingest)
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

# Header line, e.g. ">101m_A mol:protein length:154  MYOGLOBIN".
# The chain ID can be empty in the source (e.g. ">36za_ mol:protein ..."), then it is saved as NULL.
HEADER = re.compile(r">(\S+?)_(\S*)\s+mol:(\S+)\s+length:(\S+)\s*(.*)")

# COMMAND ----------

# Same ETag as last time -> file not changed, nothing to do
resp = session.head(URL, timeout=60)
resp.raise_for_status()  # stops the notebook on 404, or when all retries failed
etag = resp.headers.get("ETag")

saved = spark.sql(
    f"SELECT etag FROM {SOURCE_FILES} WHERE file_name = :file_name", args={"file_name": FILE_NAME}
).first()
if saved and etag and saved.etag == etag and spark.catalog.tableExists(TABLE):
    print(f"{FILE_NAME}: file not changed, skipped")
    dbutils.notebook.exit("skipped")

print(f"{FILE_NAME}: changed or new (ETag {etag}), downloading")

# COMMAND ----------

# Download the file to the local disk of the cluster, in pieces (it's about 70 MB)
local_path = os.path.join(tempfile.mkdtemp(), FILE_NAME)
with session.get(URL, timeout=300, stream=True) as resp:
    resp.raise_for_status()
    with open(local_path, "wb") as f:
        f.writelines(resp.iter_content(chunk_size=1024 * 1024))
print(f"Downloaded {os.path.getsize(local_path) / 1e6:.1f} MB")

# COMMAND ----------

# Read the records: a header line, then the sequence (joined if it is split over several lines)
columns = {c: [] for c in ["entry_id", "chain_id", "mol_type", "length", "name", "sequence"]}
sequence_lines = []


def save_sequence():
    if columns["entry_id"]:
        columns["sequence"].append("".join(sequence_lines))
    sequence_lines.clear()


with gzip.open(local_path, "rt", encoding="utf-8") as f:
    for line_no, line in enumerate(f, start=1):
        line = line.rstrip("\n\r")
        if line.startswith(">"):
            match = HEADER.fullmatch(line)
            if not match:
                raise ValueError(f"Unexpected header format at line {line_no}: {line[:200]}")
            save_sequence()
            entry_id, chain_id, mol_type, length, name = match.groups()
            columns["entry_id"].append(entry_id)
            columns["chain_id"].append(chain_id or None)
            columns["mol_type"].append(mol_type)
            columns["length"].append(length)
            columns["name"].append(name.strip())
        elif line:
            sequence_lines.append(line)
    save_sequence()

os.remove(local_path)
if not columns["entry_id"]:
    raise ValueError(f"{FILE_NAME} has no records")
print(f"Records read: {len(columns['entry_id'])}")

# COMMAND ----------

# Replace the whole bronze table with the new file in one step (a failed write leaves the old data)
df = spark.createDataFrame(pd.DataFrame(columns))
df = df.selectExpr("*", f"'{URL}' AS source_url")
df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABLE)
print(f"{TABLE}: {spark.table(TABLE).count()} rows")

# COMMAND ----------

# Save the new ETag, only after the data is written
spark.sql(
    f"""
    MERGE INTO {SOURCE_FILES} AS t
    USING (SELECT :file_name AS file_name, :url AS url, :etag AS etag) AS s
    ON t.file_name = s.file_name
    WHEN MATCHED THEN
      UPDATE SET t.url = s.url, t.etag = s.etag, t.downloaded_at = current_timestamp()
    WHEN NOT MATCHED THEN
      INSERT (file_name, url, etag, downloaded_at)
      VALUES (s.file_name, s.url, s.etag, current_timestamp())
    """,
    args={"file_name": FILE_NAME, "url": URL, "etag": etag},
)
print(f"{FILE_NAME}: ETag saved")

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG IDENTIFIER(:catalog);
# MAGIC SELECT * FROM bronze.bronze_pdb_seqres WHERE entry_id IN ('4hhb', '3j3q') ORDER BY entry_id, chain_id
