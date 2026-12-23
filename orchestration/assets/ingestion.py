from dagster import AssetKey, AssetSpec, MaterializeResult, asset, multi_asset
import variantvault.ingestion.clinvar as clinvar
import variantvault.ingestion.pubmed as pubmed
import variantvault.load_raw as load_raw


@asset
def clinvar_bronze() -> None:
    clinvar.run_clinvar_ingestion()


@asset
def pubmed_bronze() -> None:
    pubmed.run_pubmed_ingestion()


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