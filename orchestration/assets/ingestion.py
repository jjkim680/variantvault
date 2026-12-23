from dagster import asset 
import variantvault.ingestion.clinvar as clinvar
import variantvault.ingestion.pubmed as pubmed
import variantvault.load_raw as load_raw


@asset
def clinvar_bronze() -> None:
    clinvar.run_clinvar_ingestion()

@asset
def pubmed_bronze() -> None:
    pubmed.run_pubmed_ingestion()

@asset(deps=[clinvar_bronze, pubmed_bronze])
def raw_tables() -> None:
    load_raw.load_raw()