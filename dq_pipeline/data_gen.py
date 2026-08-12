"""
Generates synthetic "order_events" data for a given partition date.

Why synthetic + injected issues instead of a real public dataset?
- No network dependency, runs anywhere, fully reproducible.
- We can DELIBERATELY inject the exact failure modes a quality/observability
  layer is supposed to catch: nulls, duplicates, schema drift, and volume
  anomalies. That's more useful for demonstrating the platform's value than
  a clean real-world CSV would be.

Each day is a "batch" landing in the raw zone. Day 2026-01-05 intentionally
introduces a schema change (new column) and a volume spike, to give the
pipeline something real to detect.
"""
import random
from datetime import date, timedelta

import pandas as pd

RANDOM_SEED = 42


def generate_orders_for_date(run_date: date) -> pd.DataFrame:
    random.seed(RANDOM_SEED + run_date.toordinal())

    base_rows = 500
    # Day 5 = simulated volume anomaly (a big spike, e.g. a bad backfill or bot traffic)
    day_index = (run_date - date(2026, 1, 1)).days
    n_rows = base_rows
    if day_index == 4:
        n_rows = base_rows * 6  # anomalous spike

    rows = []
    for i in range(n_rows):
        order_id = f"{run_date.isoformat()}-{i:05d}"
        customer_id = random.randint(1000, 1050)
        amount = round(random.uniform(5, 500), 2)

        # Inject null amounts starting day 3 (simulates an upstream bug)
        if day_index >= 2 and random.random() < 0.03:
            amount = None

        # Inject duplicate order_ids on day 4 (simulates a retry bug double-writing)
        row = {
            "order_id": order_id,
            "customer_id": customer_id,
            "amount": amount,
            "order_ts": pd.Timestamp(run_date) + pd.Timedelta(minutes=i),
            "status": random.choice(["placed", "shipped", "delivered", "cancelled"]),
        }

        # Schema drift: from day 5 onward, source system adds a new column
        if day_index >= 4:
            row["payment_method"] = random.choice(["card", "upi", "wallet", None])

        rows.append(row)
        if day_index == 3 and random.random() < 0.02:
            rows.append(row)  # duplicate row

    df = pd.DataFrame(rows)
    return df


if __name__ == "__main__":
    for offset in range(6):
        d = date(2026, 1, 1) + timedelta(days=offset)
        df = generate_orders_for_date(d)
        print(d, len(df), list(df.columns))
