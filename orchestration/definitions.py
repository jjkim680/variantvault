"""Dagster Definitions entry point for VariantVault."""

from dagster import Definitions

defs = Definitions(
    # TODO: Register ClinVar, PubMed, load_raw, and dbt assets here.
    assets=[],
    # TODO: Register daily schedule(s) here.
    schedules=[],
    # TODO: Register DbtCliResource here once dbt assets are wired up.
    resources={},
)
