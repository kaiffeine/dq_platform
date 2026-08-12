"""
Runs Soda Core checks against the bronze Delta table.

Design decision: quality checks run as their OWN downstream asset, not
inline inside the write step. That way:
  - a quality failure is visible in the lineage graph as its own node
    (an interviewer / reviewer can see exactly what failed, not just that
    "the pipeline" failed)
  - checks can be re-run against an existing table without re-ingesting
  - it's easy to swap Soda for Great Expectations later without touching
    the ingestion code at all
"""
import duckdb
from dagster import AssetExecutionContext, MetadataValue, asset
from deltalake import DeltaTable
from soda.scan import Scan

from dq_pipeline.assets import BRONZE_PATH

CHECKS_PATH = "soda_checks/bronze_orders_checks.yml"


@asset(description="Runs Soda Core data-quality checks (schema, nulls, uniqueness, validity) against bronze_orders.")
def quality_report(context: AssetExecutionContext, bronze_orders: str) -> dict:
    # Load current state of the Delta table into an in-memory DuckDB view.
    # Soda Core's duckdb data source can then run SQL checks against it
    # exactly as if it were a native duckdb table.
    dt = DeltaTable(BRONZE_PATH)
    df = dt.to_pandas()

    # deltalake's to_pandas() returns pandas' newer pyarrow-backed "str" dtype
    # for string columns, which duckdb's pandas registration doesn't yet
    # recognize. Cast back to classic numpy "object" dtype before handing
    # the frame to duckdb — purely a dtype-compat shim, not a data change.
    for col in df.columns:
        if str(df[col].dtype) in ("str", "object"):
            df[col] = df[col].astype(object)

    con = duckdb.connect()
    con.register("bronze_orders", df)

    scan = Scan()
    scan.set_scan_definition_name("bronze_orders_quality_scan")
    scan.add_duckdb_connection(con, data_source_name="duckdb")
    scan.set_data_source_name("duckdb")
    scan.add_sodacl_yaml_file(CHECKS_PATH)
    scan.execute()

    scan_results = scan.get_scan_results()
    checks = scan_results.get("checks", [])

    passed = [c for c in checks if c.get("outcome") == "pass"]
    failed = [c for c in checks if c.get("outcome") == "fail"]

    summary_lines = [f"- [{c['outcome'].upper()}] {c['name']}" for c in checks]

    context.add_output_metadata(
        {
            "checks_passed": len(passed),
            "checks_failed": len(failed),
            "summary": MetadataValue.md("\n".join(summary_lines) or "No checks executed"),
        }
    )

    if failed:
        context.log.warning(f"{len(failed)} quality check(s) FAILED: {[c['name'] for c in failed]}")
    else:
        context.log.info(f"All {len(passed)} quality checks passed.")

    return {
        "passed": len(passed),
        "failed": len(failed),
        "failed_names": [c["name"] for c in failed],
        "has_scan_errors": bool(scan.has_error_logs()),
    }
