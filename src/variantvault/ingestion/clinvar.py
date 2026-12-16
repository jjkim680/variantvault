"""ClinVar variant extractor using NCBI E-utilities."""

from __future__ import annotations

import time
from datetime import date
from typing import Any

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from variantvault.config import get_settings


def fetch_variant_ids(genes: list[str], retmax: int = 50) -> list[str]:
    # Load Settings via get_settings() for ncbi_email, ncbi_api_key, and rate limit.
    # Query NCBI E-utilities esearch.fcgi (db="clinvar", retmode="json") for genes,
    # paginating with retstart/retmax and sleeping to respect ncbi_rate_limit_per_sec.
    # Retry transient HTTP/429/5xx errors with tenacity and return unique variant IDs.

    settings = get_settings()
    variant_ids = []

    for gene in genes:

        url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"

        params = {
            "db": "clinvar",
            "term": f"{gene}[gene]",
            "retmode": "json",
            "retmax": retmax,
            "retstart": 0,
            "email": settings.ncbi_email
        }

        if settings.ncbi_api_key:
            params["api_key"] = settings.ncbi_api_key
        
        data = _get_json(url, params)
        time.sleep(1.0 / settings.ncbi_rate_limit_per_sec)

        esearch = data.get("esearchresult", {})
        if data.get("error") or esearch.get("ERROR"):
            raise RuntimeError("esearch result has an ERROR key")
        idlist = esearch.get("idlist", [])
        variant_ids.extend(idlist)

    return list(dict.fromkeys(variant_ids))


def fetch_variant_summaries(variant_ids: list[str]) -> dict[str, Any]:
    # TODO: Return an empty payload dict early if variant_ids is empty.
    # TODO: Batch variant_ids (e.g., <=200 IDs per request) and query NCBI esummary.fcgi
    # (db="clinvar", retmode="json") passing email, optional api_key, and rate-limit sleep.
    # TODO: Retry transient errors with tenacity and merge/return the raw JSON summary payload.
    ...


def run_clinvar_ingestion(partition_date: date | None = None) -> None:
    # TODO: Default partition_date to date.today() when None and load get_settings().
    # TODO: Fetch variant IDs (e.g., ["BRCA1", "BRCA2", "TP53"]) and summaries, then
    # serialize the raw payload to deterministic JSON bytes and compute_sha256(payload).
    # TODO: Use AuditLogger(settings.postgres_dsn) as a context manager:
    #   1. Check has_succeeded_run("clinvar", partition_date, checksum); skip if True.
    #   2. Build object_key via BronzeStorageClient.build_object_key(...) and call start_run(...).
    #   3. Upload raw bytes to BronzeStorageClient and call mark_succeeded(run_id, row_count);
    #      on exception, call mark_failed(run_id, str(exc)) and re-raise.
    ...

@retry(
    retry=retry_if_exception_type(requests.RequestException),
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    reraise=True,
)
def _get_json(url: str, params: dict[str, Any]) -> dict[str, Any]:
    response = requests.get(url=url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()

if __name__ == "__main__":
    run_clinvar_ingestion()
