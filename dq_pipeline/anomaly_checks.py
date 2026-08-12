"""
Statistical volume-anomaly check.

Why this is separate from the Soda checks: Soda's SodaCL is great at
row-level and schema-level rules, but "is today's volume way outside
historical norms" needs a lookback window and a threshold — this is
simple enough to hand-roll and keeps the design honest about the
difference between a RULE-based check (Soda) and a STATISTICAL check
(this asset). In a real platform you'd likely use Soda's anomaly
detection feature or a proper time-series model here instead of a
fixed z-score-like threshold, but the mechanism is the same idea.
"""
from datetime import date

import duckdb
from dagster import AssetExecutionContext, MetadataValue, asset

from dq_pipeline.assets import CURRENT_BATCH_DATE, RUN_HISTORY_PATH

# How far today's volume can deviate from the trailing average before
# we call it an anomaly. 50% is deliberately loose for a skeleton; a
# real system would derive this from historical variance, not a flat %.
DEVIATION_THRESHOLD = 0.5
LOOKBACK_DAYS = 7


@asset(description="Flags today's ingested row count as anomalous if it deviates too far from the trailing average.")
def volume_anomaly_check(context: AssetExecutionContext, run_history: str) -> dict:
    con = duckdb.connect(run_history)
    history = con.execute(
        """
        SELECT batch_date, row_count
        FROM batch_row_counts
        WHERE batch_date < ?
        ORDER BY batch_date DESC
        LIMIT ?
        """,
        [CURRENT_BATCH_DATE, LOOKBACK_DAYS],
    ).fetchall()

    today_count = con.execute(
        "SELECT row_count FROM batch_row_counts WHERE batch_date = ?",
        [CURRENT_BATCH_DATE],
    ).fetchone()
    con.close()

    today_count = today_count[0] if today_count else 0

    if not history:
        # No baseline yet (e.g. first-ever run) — nothing to compare against.
        context.add_output_metadata({"status": "no_baseline", "today_count": today_count})
        return {"is_anomaly": False, "reason": "no historical baseline yet"}

    avg_count = sum(r[1] for r in history) / len(history)
    deviation = abs(today_count - avg_count) / avg_count if avg_count else 0
    is_anomaly = deviation > DEVIATION_THRESHOLD

    context.add_output_metadata(
        {
            "today_count": today_count,
            "trailing_avg": round(avg_count, 1),
            "deviation_pct": f"{deviation * 100:.1f}%",
            "is_anomaly": is_anomaly,
            "lookback_days_used": len(history),
        }
    )

    if is_anomaly:
        context.log.warning(
            f"Volume anomaly: {today_count} rows vs trailing avg {avg_count:.0f} "
            f"({deviation * 100:.1f}% deviation, threshold {DEVIATION_THRESHOLD * 100:.0f}%)"
        )

    return {
        "is_anomaly": is_anomaly,
        "today_count": today_count,
        "trailing_avg": avg_count,
        "deviation_pct": deviation,
    }
