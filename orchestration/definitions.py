"""Dagster Definitions entry point for VariantVault."""

from dagster import Definitions, load_assets_from_modules
from dagster_dbt import DbtCliResource

from orchestration.assets import dbt, ingestion

defs = Definitions(
    assets=load_assets_from_modules([ingestion, dbt]),
    schedules=[],
    resources={
        "dbt": DbtCliResource(project_dir=dbt.variantvault_dbt_project),
    },
)
