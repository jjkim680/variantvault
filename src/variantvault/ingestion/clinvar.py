"""ClinVar variant extractor using NCBI E-utilities."""

from __future__ import annotations

from datetime import date
from typing import Any

from variantvault.config import ONCOLOGY_GENES, get_settings
from variantvault.ingestion import ncbi


def fetch_variant_ids(genes: list[str], retmax: int = 50) -> list[str]:
    # Load Settings via get_settings() for ncbi_email, ncbi_api_key, and rate limit.
    # paginating with retstart/retmax and sleeping to respect ncbi_rate_limit_per_sec.

    return ncbi.fetch_ids("clinvar", [f"{gene}[gene]" for gene in genes], retmax)


def fetch_variant_summaries(variant_ids: list[str]) -> dict[str, Any]:
    # Return an empty payload dict early if variant_ids is empty.
    # Batch variant_ids (e.g., <=200 IDs per request)
    # (db="clinvar", retmode="json") passing email, optional api_key, and rate-limit sleep.
    # Merge/return the raw JSON summary payload.

    return ncbi.fetch_summaries("clinvar", variant_ids)


def run_clinvar_ingestion(partition_date: date | None = None) -> None:
    # Default partition_date to date.today() when None and load get_settings().
    # Fetch variant IDs (e.g., ["BRCA1", "BRCA2", "TP53"]) and summaries, then
    # serialize the raw payload to deterministic JSON bytes and compute_sha256(payload).
    # Use AuditLogger(settings.postgres_dsn) as a context manager:
    #   1. Check has_succeeded_run("clinvar", partition_date, checksum); skip if True.
    #   2. Build object_key via BronzeStorageClient.build_object_key(...) and call start_run(...).
    #   3. Upload raw bytes to BronzeStorageClient and call mark_succeeded(run_id, row_count);
    #      on exception, call mark_failed(run_id, str(exc)) and re-raise.

    settings = get_settings()
    variant_ids = fetch_variant_ids(ONCOLOGY_GENES, retmax=settings.ncbi_retmax)
    variant_summaries = fetch_variant_summaries(variant_ids)

    ncbi.run_ncbi_ingestion(variant_summaries, "clinvar", "variants.json", partition_date)


if __name__ == "__main__":
    run_clinvar_ingestion()
