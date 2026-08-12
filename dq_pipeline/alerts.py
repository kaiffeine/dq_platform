"""
Alerting asset: consumes the outputs of quality_report and
volume_anomaly_check, and sends a single consolidated alert if anything
failed. Kept as the LAST asset in the graph on purpose — you want one
alert per run, not one per failed check (alert fatigue is a real
platform-team problem, and this is the kind of design decision worth
mentioning in an interview).

No Slack webhook is required to run this skeleton: if SLACK_WEBHOOK_URL
isn't set, it just logs what WOULD have been sent. Set the env var to
wire it up to a real channel.
"""
import os

import requests
from dagster import AssetExecutionContext, asset


@asset(description="Sends one consolidated Slack alert (or logs locally) if quality or anomaly checks failed.")
def pipeline_alert(
    context: AssetExecutionContext, quality_report: dict, volume_anomaly_check: dict
) -> None:
    problems = []

    if quality_report["failed"] > 0:
        problems.append(
            f"{quality_report['failed']} data quality check(s) failed: "
            f"{', '.join(quality_report['failed_names'])}"
        )

    if volume_anomaly_check.get("is_anomaly"):
        problems.append(
            f"Volume anomaly detected: {volume_anomaly_check['today_count']} rows "
            f"vs trailing avg {volume_anomaly_check['trailing_avg']:.0f} "
            f"({volume_anomaly_check['deviation_pct'] * 100:.1f}% deviation)"
        )

    if not problems:
        context.log.info("Pipeline healthy — no alert sent.")
        return

    message = "🚨 *bronze_orders pipeline issues detected*\n" + "\n".join(f"- {p}" for p in problems)

    webhook_url = os.environ.get("SLACK_WEBHOOK_URL")
    if webhook_url:
        try:
            requests.post(webhook_url, json={"text": message}, timeout=5)
            context.log.info("Alert sent to Slack.")
        except Exception as e:
            context.log.error(f"Failed to send Slack alert: {e}")
    else:
        context.log.warning(f"[NO WEBHOOK CONFIGURED] Would have sent:\n{message}")
