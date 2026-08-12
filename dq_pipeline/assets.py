"""
Core pipeline assets.

Design choice: Dagster's asset-based model (vs. classic Airflow DAGs of tasks)
lets us declare WHAT each dataset is (raw_orders, bronze_orders, quality_report)
rather than just the order operations run in. This maps more directly to how
a data platform team reasons about lineage: "what depends on what", not
"what task ran after what task". It's also the direction Airflow itself is
moving in (Airflow 3 datasets/assets), so it's a fair signal of current
practice either way.
"""
from datetime import date

import duckdb
import pandas as pd
from dagster import AssetExecutionContext, MetadataValue, asset
from deltalake import DeltaTable, write_deltalake

from dq_pipeline.data_gen import generate_orders_for_date

LAKE_ROOT = "dq_pipeline/data_lake"
BRONZE_PATH = f"{LAKE_ROOT}/bronze_orders"
RUN_HISTORY_PATH = f"{LAKE_ROOT}/run_history.duckdb"

# The batch we're simulating "today" as. In a real pipeline this would be
# the Dagster partition being materialized; kept simple here for a skeleton.
import os

CURRENT_BATCH_DATE = date(*(int(x) for x in os.environ.get("DQ_BATCH_DATE", "2026-01-06").split("-")))


@asset(description="Raw landing zone read for the current batch date (simulates a source extract).")
def raw_orders(context: AssetExecutionContext) -> pd.DataFrame:
    df = generate_orders_for_date(CURRENT_BATCH_DATE)
    context.add_output_metadata(
        {
            "row_count": len(df),
            "columns": MetadataValue.text(", ".join(df.columns)),
            "batch_date": str(CURRENT_BATCH_DATE),
        }
    )
    return df


@asset(description="Writes raw orders into a Delta Lake table (bronze layer), append mode, schema-merge enabled.")
def bronze_orders(context: AssetExecutionContext, raw_orders: pd.DataFrame) -> str:
    # schema_mode="merge" is the deliberate design decision here: real upstream
    # systems add columns over time (see payment_method on day 5). Rejecting
    # the write on schema drift would be safer but breaks the pipeline daily;
    # merging is the pragmatic default, with drift SURFACED (not silently
    # ignored) by the schema-drift quality check downstream.
    write_deltalake(BRONZE_PATH, raw_orders, mode="append", schema_mode="merge")

    dt = DeltaTable(BRONZE_PATH)
    context.add_output_metadata(
        {
            "delta_version": dt.version(),
            "table_path": BRONZE_PATH,
            "rows_written": len(raw_orders),
        }
    )
    return BRONZE_PATH


@asset(description="Tracks daily row counts over time in a small DuckDB table, used by the anomaly detector.")
def run_history(context: AssetExecutionContext, bronze_orders: str, raw_orders: pd.DataFrame) -> str:
    con = duckdb.connect(RUN_HISTORY_PATH)
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS batch_row_counts (
            batch_date DATE,
            row_count BIGINT
        )
        """
    )
    con.execute(
        "DELETE FROM batch_row_counts WHERE batch_date = ?", [CURRENT_BATCH_DATE]
    )
    con.execute(
        "INSERT INTO batch_row_counts VALUES (?, ?)",
        [CURRENT_BATCH_DATE, len(raw_orders)],
    )
    con.close()
    context.add_output_metadata({"batch_date": str(CURRENT_BATCH_DATE), "row_count": len(raw_orders)})
    return RUN_HISTORY_PATH
