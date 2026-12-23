"""Dagster Definitions entry point for VariantVault."""

from dagster import Definitions, load_assets_from_modules
from orchestration.assets import ingestion

defs = Definitions(
    # TODO: Register ClinVar, PubMed, load_raw, and dbt assets here.
    assets=load_assets_from_modules([ingestion]),
    # TODO: Register daily schedule(s) here.
    schedules=[],
    # TODO: Register DbtCliResource here once dbt assets are wired up.
    resources={},
)
