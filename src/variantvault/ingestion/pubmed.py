"""NCBI E-utilities (PubMed) citation metadata extractor."""

from __future__ import annotations

from datetime import date
from typing import Any

from variantvault.config import ONCOLOGY_GENES, get_settings
from variantvault.ingestion import ncbi


def fetch_pubmed_ids(queries: list[str], retmax: int = 50) -> list[str]:
    # Load Settings via get_settings() for ncbi_email, ncbi_api_key, and rate limit.
    # sleeping to respect ncbi_rate_limit_per_sec and checking for data["error"]/esearch["ERROR"].
    # Return deduplicated PMIDs preserving order (e.g., list(dict.fromkeys(...))).

    return ncbi.fetch_ids("pubmed", queries, retmax)


def fetch_pubmed_summaries(pmids: list[str]) -> dict[str, Any]:
    # Return {} early if pmids is empty.
    # Batch pmids (<=200 IDs per request) and query NCBI esummary.fcgi
    # (db="pubmed", id=",".join(batch), retmode="json") with email, optional api_key, and sleep.
    # nerge header/uids/per-PMID entries, and return
    # {"header": header, "result": merged_result}.

    return ncbi.fetch_summaries("pubmed", pmids)


def run_pubmed_ingestion(partition_date: date | None = None) -> None:
    # Default partition_date to date.today() when None and load get_settings().
    # Fetch PMIDs (e.g., for BRCA1, BRCA2, TP53) and summaries, serialize to deterministic
    # JSON bytes (sort_keys=True), and compute_sha256(payload).
    # Use AuditLogger(settings.postgres_dsn) as a context manager:
    #   1. Skip if has_succeeded_run("pubmed", partition_date, checksum) is True.
    #   2. Build object_key via BronzeStorageClient.build_object_key(...) and call start_run(...).
    #   3. Upload bytes to BronzeStorageClient and mark_succeeded(run_id, row_count);
    #      on exception, mark_failed(run_id, str(exc)) and re-raise.

    settings = get_settings()
    queries = [f"{gene}[Title/Abstract]" for gene in ONCOLOGY_GENES]

    pubmed_ids = fetch_pubmed_ids(queries, retmax=settings.ncbi_retmax)
    pubmed_summaries = fetch_pubmed_summaries(pubmed_ids)

    ncbi.run_ncbi_ingestion(pubmed_summaries, "pubmed", "articles.json", partition_date)


if __name__ == "__main__":
    run_pubmed_ingestion()
