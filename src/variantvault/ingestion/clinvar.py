"""ClinVar variant extractor using NCBI E-utilities."""

from __future__ import annotations

import json
import time
from datetime import date
from typing import Any

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from variantvault.audit import AuditLogger, compute_sha256
from variantvault.config import get_settings
from variantvault.storage import BronzeStorageClient


def fetch_variant_ids(genes: list[str], retmax: int = 50) -> list[str]:
    # Load Settings via get_settings() for ncbi_email, ncbi_api_key, and rate limit.
    # Query NCBI E-utilities esearch.fcgi (db="clinvar", retmode="json") for genes,
    # paginating with retstart/retmax and sleeping to respect ncbi_rate_limit_per_sec.
    # Retry transient HTTP/429/5xx errors with tenacity and return unique variant IDs.

    settings = get_settings()
    variant_ids = []

    url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"

    for gene in genes:
        params = {
            "db": "clinvar",
            "term": f"{gene}[gene]",
            "retmode": "json",
            "retmax": retmax,
            "retstart": 0,
            "email": settings.ncbi_email,
        }

        if settings.ncbi_api_key:
            params["api_key"] = settings.ncbi_api_key

        data = _get_json(url, params)
        time.sleep(1.0 / settings.ncbi_rate_limit_per_sec)

        esearch = data.get("esearchresult", {})

        err = data.get("error") or esearch.get("ERROR")
        if err:
            raise RuntimeError(f"NCBI esearch error: {err}")

        idlist = esearch.get("idlist", [])
        variant_ids.extend(idlist)

    return list(dict.fromkeys(variant_ids))


def fetch_variant_summaries(variant_ids: list[str]) -> dict[str, Any]:
    # Return an empty payload dict early if variant_ids is empty.
    # Batch variant_ids (e.g., <=200 IDs per request) and query NCBI esummary.fcgi
    # (db="clinvar", retmode="json") passing email, optional api_key, and rate-limit sleep.
    # Retry transient errors with tenacity and merge/return the raw JSON summary payload.  
  
    settings = get_settings()

    if len(variant_ids) == 0:
        return {}

    batch_size = 200

    url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi"

    header: dict[str, Any] = {}
    all_uids: list[str] = []
    merged_result: dict[str, Any] = {}

    for i in range(0, len(variant_ids), batch_size):
        batch = variant_ids[i : i + batch_size]

        ids = ",".join(batch)

        params = {"db": "clinvar", "id": ids, "retmode": "json", "email": settings.ncbi_email}

        if settings.ncbi_api_key:
            params["api_key"] = settings.ncbi_api_key

        data = _get_json(url, params)
        time.sleep(1.0 / settings.ncbi_rate_limit_per_sec)

        esummary_result = data.get("result", {})

        err = data.get("error") or esummary_result.get("ERROR")
        if err:
            raise RuntimeError(f"NCBI esummary error: {err}")

        if not header:
            header = data.get("header", {})

        uids = esummary_result.get("uids", [])
        all_uids.extend(uids)

        for uid in uids:
            if uid in esummary_result:
                merged_result[uid] = esummary_result[uid]

    merged_result["uids"] = list(dict.fromkeys(all_uids))

    return {"header": header, "result": merged_result}


def run_clinvar_ingestion(partition_date: date | None = None) -> None:
    # Default partition_date to date.today() when None and load get_settings().
    # Fetch variant IDs (e.g., ["BRCA1", "BRCA2", "TP53"]) and summaries, then
    # serialize the raw payload to deterministic JSON bytes and compute_sha256(payload).
    # Use AuditLogger(settings.postgres_dsn) as a context manager:
    #   1. Check has_succeeded_run("clinvar", partition_date, checksum); skip if True.
    #   2. Build object_key via BronzeStorageClient.build_object_key(...) and call start_run(...).
    #   3. Upload raw bytes to BronzeStorageClient and call mark_succeeded(run_id, row_count);
    #      on exception, call mark_failed(run_id, str(exc)) and re-raise.

    source_name = "clinvar"

    if partition_date is None:
        partition_date = date.today()

    settings = get_settings()

    genes = ["BRCA1", "BRCA2", "TP53"]

    variant_ids = fetch_variant_ids(genes)
    variant_summaries = fetch_variant_summaries(variant_ids)

    row_count = len(variant_summaries.get("result", {}).get("uids", []))

    payload = json.dumps(variant_summaries, sort_keys=True).encode("utf-8")
    sha256_checksum = compute_sha256(payload)

    with AuditLogger(settings.postgres_dsn) as al:
        if not al.has_succeeded_run(source_name, partition_date, sha256_checksum):
            storage = BronzeStorageClient(settings)
            object_key = storage.build_object_key(
                source_name=source_name, partition_date=partition_date, filename="variants.json"
            )
            run_id = al.start_run(
                source_name=source_name,
                partition_date=partition_date,
                object_key=object_key,
                sha256_checksum=sha256_checksum,
            )

            try:
                storage.upload_bytes(object_key, payload, content_type="application/json")
                al.mark_succeeded(run_id=run_id, row_count=row_count)
                print("Upload Success!")
            except Exception as exc:
                al.mark_failed(run_id=run_id, error_message=str(exc))
                print("Upload Failed")
                raise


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
