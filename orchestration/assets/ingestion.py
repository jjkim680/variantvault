from datetime import date

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    Backoff,
    DailyPartitionsDefinition,
    MaterializeResult,
    RetryPolicy,
    asset,
    multi_asset,
)

import variantvault.ingestion.clinvar as clinvar
import variantvault.ingestion.pubmed as pubmed
import variantvault.load_raw as load_raw

ncbi_retry_policy = RetryPolicy(
    max_retries=3,
    delay=30,
    backoff=Backoff.EXPONENTIAL,
)

daily_partitions = DailyPartitionsDefinition(start_date="2026-12-14")


@asset(partitions_def=daily_partitions, retry_policy=ncbi_retry_policy)
def clinvar_bronze(context: AssetExecutionContext) -> None:
    partition_date = date.fromisoformat(context.partition_key)
    context.log.info(f"Ingesting ClinVar for {partition_date}")
    clinvar.run_clinvar_ingestion(partition_date=partition_date)


@asset(partitions_def=daily_partitions, retry_policy=ncbi_retry_policy)
def pubmed_bronze(context: AssetExecutionContext) -> None:
    partition_date = date.fromisoformat(context.partition_key)
    context.log.info(f"Ingesting PubMed for {partition_date}")
    pubmed.run_pubmed_ingestion(partition_date=partition_date)


@multi_asset(
    specs=[
        AssetSpec(key=AssetKey(["raw", "clinvar_variants"]), deps=[clinvar_bronze]),
        AssetSpec(key=AssetKey(["raw", "pubmed_articles"]), deps=[pubmed_bronze]),
    ]
)
def load_raw_tables():
    load_raw.load_raw()
    yield MaterializeResult(asset_key=AssetKey(["raw", "clinvar_variants"]))
    yield MaterializeResult(asset_key=AssetKey(["raw", "pubmed_articles"]))
