"""NCBI E-utilities (PubMed) citation metadata extractor."""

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


def fetch_pubmed_ids(queries: list[str], retmax: int = 50) -> list[str]:
    # Load Settings via get_settings() for ncbi_email, ncbi_api_key, and rate limit.
    # Query NCBI esearch.fcgi (db="pubmed", retmode="json") for each query,
    # sleeping to respect ncbi_rate_limit_per_sec and checking for data["error"]/esearch["ERROR"].
    # Return deduplicated PMIDs preserving order (e.g., list(dict.fromkeys(...))).

    settings = get_settings()
    pmids = []

    url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"

    for query in queries:
        params = {
            "db": "pubmed",
            "term": query,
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
        pmids.extend(idlist)

    return list(dict.fromkeys(pmids))


def fetch_pubmed_summaries(pmids: list[str]) -> dict[str, Any]:
    # Return {} early if pmids is empty.
    # Batch pmids (<=200 IDs per request) and query NCBI esummary.fcgi
    # (db="pubmed", id=",".join(batch), retmode="json") with email, optional api_key, and sleep.
    # Check for API errors, merge header/uids/per-PMID entries, and return
    # {"header": header, "result": merged_result}.

    settings = get_settings()

    if len(pmids) == 0:
        return {}

    batch_size = 200

    url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi"

    header: dict[str, Any] = {}
    all_uids: list[str] = []
    merged_result: dict[str, Any] = {}

    for i in range(0, len(pmids), batch_size):
        batch = pmids[i : i + batch_size]

        ids = ",".join(batch)

        params = {"db": "pubmed", "id": ids, "retmode": "json", "email": settings.ncbi_email}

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


def run_pubmed_ingestion(partition_date: date | None = None) -> None:
    # Default partition_date to date.today() when None and load get_settings().
    # Fetch PMIDs (e.g., for BRCA1, BRCA2, TP53) and summaries, serialize to deterministic
    # JSON bytes (sort_keys=True), and compute_sha256(payload).
    # Use AuditLogger(settings.postgres_dsn) as a context manager:
    #   1. Skip if has_succeeded_run("pubmed", partition_date, checksum) is True.
    #   2. Build object_key via BronzeStorageClient.build_object_key(...) and call start_run(...).
    #   3. Upload bytes to BronzeStorageClient and mark_succeeded(run_id, row_count);
    #      on exception, mark_failed(run_id, str(exc)) and re-raise.

    source_name = "pubmed"

    if partition_date is None:
        partition_date = date.today()

    settings = get_settings()

    genes = ["BRCA1[Title/Abstract]", "BRCA2[Title/Abstract]", "TP53[Title/Abstract]"]

    pubmed_ids = fetch_pubmed_ids(genes)
    pubmed_summaries = fetch_pubmed_summaries(pubmed_ids)

    row_count = len(pubmed_summaries.get("result", {}).get("uids", []))

    payload = json.dumps(pubmed_summaries, sort_keys=True).encode("utf-8")
    sha256_checksum = compute_sha256(payload)

    with AuditLogger(settings.postgres_dsn) as al:
        if not al.has_succeeded_run(source_name, partition_date, sha256_checksum):
            storage = BronzeStorageClient(settings)
            object_key = storage.build_object_key(
                source_name=source_name, partition_date=partition_date, filename="articles.json"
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
        else:  # skip duplicate run
            print("Skipped duplicate run.")


@retry(
    retry=retry_if_exception_type(requests.RequestException),
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    reraise=True,
)
def _get_json(url: str, params: dict[str, Any]) -> dict[str, Any]:
    # Decorate with @retry (tenacity) on requests.RequestException and fetch JSON with timeout
    # and raise_for_status() (or reuse a shared helper across clinvar.py and pubmed.py).

    response = requests.get(url=url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()


if __name__ == "__main__":
    run_pubmed_ingestion()
