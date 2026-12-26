"""
Incremental loading: read only the new files, then merge them into the silver tables.

1. ingest            new CSV files -> bronze (append only), with Auto Loader and a checkpoint
2. pending           the bronze rows whose file has not been loaded into silver yet
3. merge_customers   customers -> history table: a changed customer closes the old version and adds a new one (SCD2)
   merge_transactions   transactions -> inserted once, even if a file sends them again
4. mark_loaded       remember the files, only after the merge has worked

Every step can run again after a failure without losing or repeating rows.
"""
from __future__ import annotations

import os
import shutil
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cdd.rules import AS_OF
from cdd.transforms import CUSTOMER_COLUMNS

RAW_COLUMNS = {
    "customers": CUSTOMER_COLUMNS,
    "beneficial_owners": ["customer_id", "owner_name", "ownership_pct"],
    "transactions": ["transaction_id", "customer_id", "txn_date", "amount_gbp", "direction", "counterparty_country"],
}
HISTORY = "silver_customers_history"
LOADED_FILES = "silver_loaded_files"


# ---------- Bronze ----------

def ingest(spark: SparkSession, name: str, folder: str, checkpoints: str, source: str = "cloudFiles") -> None:
    """Append the new `name*.csv` files in `folder` to bronze_<name>.

    The checkpoint remembers which files were read. Without a checkpoint, the bronze table is rebuilt from all
    the files, so deleting the checkpoint is how to ask for a full reload.
    `source` is Auto Loader ("cloudFiles") in Databricks; the tests use Spark's own "csv" file stream.
    """
    table, checkpoint = f"bronze_{name}", f"{checkpoints}/bronze_{name}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {LOADED_FILES} "
              "(dataset STRING, source_file STRING, loaded_at TIMESTAMP) USING DELTA")
    if not (os.path.exists(checkpoint) and spark.catalog.tableExists(table)):
        shutil.rmtree(checkpoint, ignore_errors=True)
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"DELETE FROM {LOADED_FILES} WHERE dataset = '{name}'")

    reader = (spark.readStream.format(source).option("header", True).option("pathGlobFilter", f"{name}*.csv")
              .schema(", ".join(f"{column} STRING" for column in RAW_COLUMNS[name])))
    if source == "cloudFiles":           # values that do not fit the columns are kept, not lost
        reader = reader.option("cloudFiles.format", "csv").option("rescuedDataColumn", "_rescued_data")
        files = reader.load(folder)
    else:
        files = reader.load(folder).withColumn("_rescued_data", F.lit(None).cast("string"))

    file_name = F.col("_metadata.file_name")
    # customers_2025-01-06.csv is the extract of 6 January; a file with no date is the first full extract
    file_date = F.regexp_extract(file_name, r"_(\d{4}-\d{2}-\d{2})\.csv$", 1)
    (files.withColumn("_source_file", file_name)
          .withColumn("_extract_date", F.when(file_date == "", F.lit(AS_OF)).otherwise(F.to_date(file_date)))
          .withColumn("_ingested_at", F.current_timestamp())
          .writeStream.trigger(availableNow=True)
          .option("checkpointLocation", checkpoint)
          .toTable(table)
          .awaitTermination())


def pending(spark: SparkSession, name: str) -> DataFrame:
    """Bronze rows from files not yet loaded into silver. Stops if a file does not have the expected columns."""
    loaded = (spark.table(LOADED_FILES).filter(F.col("dataset") == name)
              .select(F.col("source_file").alias("_source_file")))
    rows = spark.table(f"bronze_{name}").join(loaded, "_source_file", "left_anti")
    bad_files = [r[0] for r in rows.filter("_rescued_data IS NOT NULL").select("_source_file").distinct().collect()]
    if bad_files:
        raise ValueError(f"Unexpected columns in {sorted(bad_files)}. Delete their rows from bronze_{name}, "
                         "then upload corrected files under new names.")
    return rows


def mark_loaded(spark: SparkSession, name: str, files: list[str]) -> None:
    """Record files as loaded. Call it after the silver table is written."""
    if files:
        rows = spark.range(1).select(F.lit(name).alias("dataset"), F.explode(F.lit(files)).alias("source_file"),
                                     F.current_timestamp().alias("loaded_at"))
        rows.write.mode("append").saveAsTable(LOADED_FILES)


def file_names(rows: DataFrame) -> list[str]:
    return sorted(r[0] for r in rows.select("_source_file").distinct().collect())


# ---------- Silver ----------

def _differs(left: str, right: str):
    """True if any customer attribute is different (null-safe)."""
    return reduce(lambda a, b: a | b, [~F.col(f"{left}.{column}").eqNullSafe(F.col(f"{right}.{column}"))
                                       for column in CUSTOMER_COLUMNS if column != "customer_id"])


def merge_customers(spark: SparkSession, changes: DataFrame) -> None:
    """Merge typed customers (CUSTOMER_COLUMNS and _extract_date) into the history table, one extract at a time.

    valid_from is the extract date; valid_to is the date the next version starts, or null for the current one.
    Unchanged customers, and extracts older than the current version, change nothing.
    """
    if not spark.catalog.tableExists(HISTORY):
        (changes.select(*CUSTOMER_COLUMNS, F.col("_extract_date").alias("valid_from"),
                        F.lit(None).cast("date").alias("valid_to"), F.lit(True).alias("is_current"))
                .limit(0).write.saveAsTable(HISTORY))

    dates = sorted(r[0] for r in changes.select("_extract_date").distinct().collect())
    for extract_date in dates:
        extract = (changes.filter(F.col("_extract_date") == F.lit(extract_date))
                   .select(*CUSTOMER_COLUMNS, F.col("_extract_date").alias("valid_from"))
                   .dropDuplicates(["customer_id"]))
        is_newer = F.col("new.valid_from") > F.col("old.valid_from")
        changed = (extract.alias("new")
                   .join(spark.table(HISTORY).filter("is_current").alias("old"),
                         F.col("new.customer_id") == F.col("old.customer_id"))
                   .filter(is_newer & _differs("new", "old"))
                   .select("new.*"))
        # A changed customer appears twice: with its id, to close the old version, and with no merge key, to be inserted
        staged = (extract.withColumn("merge_key", F.col("customer_id"))
                  .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string"))))
        (DeltaTable.forName(spark, HISTORY).alias("old")
         .merge(staged.alias("new"), "old.customer_id = new.merge_key AND old.is_current")
         .whenMatchedUpdate(is_newer & _differs("new", "old"),
                            {"valid_to": "new.valid_from", "is_current": "false"})
         .whenNotMatchedInsert(values={**{column: f"new.{column}" for column in [*CUSTOMER_COLUMNS, "valid_from"]},
                                       "valid_to": "CAST(NULL AS DATE)", "is_current": "true"})
         .execute())


def current_customers(spark: SparkSession) -> DataFrame:
    return spark.table(HISTORY).filter("is_current").select(*CUSTOMER_COLUMNS)


def merge_transactions(spark: SparkSession, transactions: DataFrame, table: str = "silver_transactions") -> None:
    """Insert the transactions that are not in the table yet."""
    if not spark.catalog.tableExists(table):
        transactions.limit(0).write.saveAsTable(table)
    (DeltaTable.forName(spark, table).alias("old")
     .merge(transactions.dropDuplicates(["transaction_id"]).alias("new"), "old.transaction_id = new.transaction_id")
     .whenNotMatchedInsertAll()
     .execute())
