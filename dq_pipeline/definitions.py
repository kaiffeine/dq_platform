from dagster import Definitions, load_assets_from_modules

from dq_pipeline import alerts, anomaly_checks, assets, quality_checks

all_assets = load_assets_from_modules([assets, quality_checks, anomaly_checks, alerts])

defs = Definitions(assets=all_assets)
