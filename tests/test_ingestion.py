"""Unit tests for ingestion parsing and idempotency."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from variantvault.audit import compute_sha256
from variantvault.config import Settings
from variantvault.ingestion import clinvar, ncbi, pubmed
from variantvault.storage import BronzeStorageClient

# ---------------------------------------------------------------------------
# Boilerplate fixtures & test doubles
# ---------------------------------------------------------------------------


@pytest.fixture
def test_settings() -> Settings:
    """Return isolated Settings that never read local .env or hit live services."""
    return Settings(
        _env_file=None,
        postgres_user="variantvault",
        postgres_password="test_password",
        postgres_db="variantvault",
        minio_root_user="minioadmin",
        minio_root_password="test_password",
        ncbi_email="test@example.com",
        ncbi_api_key=None,
    )


@pytest.fixture
def sample_esearch_responses() -> dict[str, dict[str, Any]]:
    """Fake esearch payloads keyed by gene query term (includes an overlapping ID)."""
    return {
        "BRCA1[gene]": {"esearchresult": {"idlist": ["101", "102"]}},
        "TP53[gene]": {"esearchresult": {"idlist": ["102", "103"]}},
    }


@pytest.fixture
def sample_pubmed_esearch_responses() -> dict[str, dict[str, Any]]:
    """Fake esearch payloads keyed by gene query term (includes an overlapping ID)."""
    return {
        "BRCA1": {"esearchresult": {"idlist": ["101", "102"]}},
        "TP53": {"esearchresult": {"idlist": ["102", "103"]}},
    }


@pytest.fixture
def sample_esummary_batches() -> list[dict[str, Any]]:
    """Two fake esummary batch responses matching NCBI's JSON structure."""
    return [
        {
            "header": {"type": "esummary", "version": "0.3"},
            "result": {
                "uids": ["101", "102"],
                "101": {"uid": "101", "title": "BRCA1 variant 1"},
                "102": {"uid": "102", "title": "BRCA1/TP53 shared variant"},
            },
        },
        {
            "header": {"type": "esummary", "version": "0.3"},
            "result": {
                "uids": ["103"],
                "103": {"uid": "103", "title": "TP53 variant 3"},
            },
        },
    ]


class FakeBronzeStorageClient:
    """In-memory stand-in for BronzeStorageClient."""

    def __init__(self, settings: Settings, should_fail: bool = False) -> None:
        self.settings = settings
        self.should_fail = should_fail
        self.uploaded: dict[str, bytes] = {}

    def build_object_key(self, source_name: str, partition_date: date, filename: str) -> str:
        return f"{source_name}/dt={partition_date.isoformat()}/{filename}"

    def upload_bytes(
        self,
        object_key: str,
        payload: bytes,
        content_type: str = "application/octet-stream",
    ) -> str:
        if self.should_fail:
            raise RuntimeError("Simulated S3 upload failure")
        self.uploaded[object_key] = payload
        return f"s3://{self.settings.minio_bucket_bronze}/{object_key}"


class FakeAuditLogger:
    """In-memory stand-in for AuditLogger."""

    def __init__(self, dsn: str, already_succeeded: bool = False) -> None:
        self.dsn = dsn
        self.already_succeeded = already_succeeded
        self.started_runs: list[dict[str, Any]] = []
        self.succeeded_runs: list[tuple[int, int]] = []
        self.failed_runs: list[tuple[int, str]] = []

    def __enter__(self) -> FakeAuditLogger:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def has_succeeded_run(
        self,
        source_name: str,
        partition_date: date,
        sha256_checksum: str,
    ) -> bool:
        return self.already_succeeded

    def start_run(
        self,
        source_name: str,
        partition_date: date,
        object_key: str,
        sha256_checksum: str,
        row_count: int = 0,
    ) -> int:
        run_id = len(self.started_runs) + 1
        self.started_runs.append(
            {
                "run_id": run_id,
                "source_name": source_name,
                "partition_date": partition_date,
                "object_key": object_key,
                "sha256_checksum": sha256_checksum,
                "row_count": row_count,
            }
        )
        return run_id

    def mark_succeeded(self, run_id: int, row_count: int) -> None:
        self.succeeded_runs.append((run_id, row_count))

    def mark_failed(self, run_id: int, error_message: str) -> None:
        self.failed_runs.append((run_id, error_message))


def test_compute_sha256_is_deterministic() -> None:
    # Assert compute_sha256 returns the same 64-char hex digest for identical bytes
    # and a different digest when payload changes by 1 byte.
    first = compute_sha256(b'{"variant": "BRCA1"}')
    second = compute_sha256(b'{"variant": "BRCA1"}')
    different = compute_sha256(b'{"variant": "BRCA2"}')

    assert len(first) == 64
    assert first == second
    assert first != different


def test_build_object_key(test_settings: Settings) -> None:
    # Instantiate BronzeStorageClient(test_settings, s3_client=object()) and verify
    # build_object_key("clinvar", date(2026, 12, 16), "variants.json")
    # returns "clinvar/dt=2026-12-16/variants.json".
    bsc = BronzeStorageClient(test_settings, s3_client=object())

    key = bsc.build_object_key("clinvar", date(2026, 12, 16), "variants.json")
    assert key == "clinvar/dt=2026-12-16/variants.json"


def test_fetch_variant_ids_deduplicates_and_raises_on_api_error(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
    sample_esearch_responses: dict[str, dict[str, Any]],
) -> None:
    # Monkeypatch ncbi.get_settings -> test_settings, time.sleep -> no-op,
    # and ncbi._get_json to return sample_esearch_responses[params["term"]].
    # Assert fetch_variant_ids(["BRCA1", "TP53"]) returns ["101", "102", "103"].
    # Also test that an {"esearchresult": {"ERROR": "bad query"}} response raises RuntimeError.

    monkeypatch.setattr(ncbi, "get_settings", lambda: test_settings)
    monkeypatch.setattr(ncbi.time, "sleep", lambda _: None)

    def fake_get_json(url: str, params: dict[str, Any]) -> dict[str, Any]:
        assert params["db"] == "clinvar"
        return sample_esearch_responses[params["term"]]

    monkeypatch.setattr(ncbi, "_get_json", fake_get_json)

    assert clinvar.fetch_variant_ids(["BRCA1", "TP53"]) == ["101", "102", "103"]

    monkeypatch.setattr(
        ncbi,
        "_get_json",
        lambda url, params: {"esearchresult": {"ERROR": "bad query"}},
    )
    with pytest.raises(RuntimeError, match="bad query"):
        clinvar.fetch_variant_ids(["BRCA1"])


def test_fetch_variant_summaries_merges_batches_and_handles_empty(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
    sample_esummary_batches: list[dict[str, Any]],
) -> None:
    # Assert fetch_variant_summaries([]) returns {}.
    # Monkeypatch ncbi.get_settings, time.sleep, and ncbi._get_json (returning
    # sample_esummary_batches across calls or forcing >1 batch) and verify merged "uids"
    # and per-UID entries are all present in the returned dict.

    monkeypatch.setattr(ncbi, "get_settings", lambda: test_settings)
    assert clinvar.fetch_variant_summaries([]) == {}

    monkeypatch.setattr(ncbi.time, "sleep", lambda _: None)
    batches = iter(sample_esummary_batches)

    def fake_get_json(url: str, params: dict[str, Any]) -> dict[str, Any]:
        assert params["db"] == "clinvar"
        return next(batches)

    monkeypatch.setattr(ncbi, "_get_json", fake_get_json)

    data = clinvar.fetch_variant_summaries([str(i) for i in range(201)])
    assert data["result"] == {
        "uids": ["101", "102", "103"],
        "101": {"uid": "101", "title": "BRCA1 variant 1"},
        "102": {"uid": "102", "title": "BRCA1/TP53 shared variant"},
        "103": {"uid": "103", "title": "TP53 variant 3"},
    }
    assert data["header"] == {"type": "esummary", "version": "0.3"}


def test_run_clinvar_ingestion_skips_when_already_succeeded(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
) -> None:
    # Monkeypatch get_settings, fetch_variant_ids, fetch_variant_summaries,
    # BronzeStorageClient -> FakeBronzeStorageClient, and AuditLogger -> FakeAuditLogger(..., True).
    # Run run_clinvar_ingestion(date(2026, 12, 16)) and assert nothing was uploaded
    # and started_runs is empty.

    fake_storage = FakeBronzeStorageClient(test_settings)
    fake_audit = FakeAuditLogger(test_settings.postgres_dsn, already_succeeded=True)

    monkeypatch.setattr(clinvar, "get_settings", lambda: test_settings)
    monkeypatch.setattr(ncbi, "get_settings", lambda: test_settings)
    monkeypatch.setattr(clinvar, "fetch_variant_ids", lambda genes, retmax=50: ["101", "102"])
    monkeypatch.setattr(
        clinvar,
        "fetch_variant_summaries",
        lambda ids: {"header": {}, "result": {"uids": ["101", "102"]}},
    )
    monkeypatch.setattr(ncbi, "BronzeStorageClient", lambda settings: fake_storage)
    monkeypatch.setattr(ncbi, "AuditLogger", lambda dsn: fake_audit)

    clinvar.run_clinvar_ingestion(date(2026, 12, 16))

    assert fake_storage.uploaded == {}
    assert fake_audit.started_runs == []


def test_run_clinvar_ingestion_uploads_and_marks_failed_on_error(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
) -> None:
    sample_summary = {"header": {}, "result": {"uids": ["101", "102"]}}
    run_date = date(2026, 12, 16)

    monkeypatch.setattr(clinvar, "get_settings", lambda: test_settings)
    monkeypatch.setattr(ncbi, "get_settings", lambda: test_settings)
    monkeypatch.setattr(clinvar, "fetch_variant_ids", lambda genes, retmax=50: ["101", "102"])
    monkeypatch.setattr(clinvar, "fetch_variant_summaries", lambda ids: sample_summary)

    # 1. Happy path: uploads Bronze JSON and marks the audit run succeeded.
    fake_storage = FakeBronzeStorageClient(test_settings)
    fake_audit = FakeAuditLogger(test_settings.postgres_dsn, already_succeeded=False)
    monkeypatch.setattr(ncbi, "BronzeStorageClient", lambda settings: fake_storage)
    monkeypatch.setattr(ncbi, "AuditLogger", lambda dsn: fake_audit)

    clinvar.run_clinvar_ingestion(run_date)

    expected_key = "clinvar/dt=2026-12-16/variants.json"
    assert expected_key in fake_storage.uploaded
    assert fake_audit.succeeded_runs == [(1, 2)]
    assert fake_audit.failed_runs == []

    # 2. Failure path: upload error propagates and marks the audit run failed.
    failing_storage = FakeBronzeStorageClient(test_settings, should_fail=True)
    failing_audit = FakeAuditLogger(test_settings.postgres_dsn, already_succeeded=False)
    monkeypatch.setattr(ncbi, "BronzeStorageClient", lambda settings: failing_storage)
    monkeypatch.setattr(ncbi, "AuditLogger", lambda dsn: failing_audit)

    with pytest.raises(RuntimeError, match="Simulated S3 upload failure"):
        clinvar.run_clinvar_ingestion(run_date)

    assert failing_audit.succeeded_runs == []
    assert failing_audit.failed_runs == [(1, "Simulated S3 upload failure")]


def test_fetch_pubmed_ids_deduplicates_and_raises_on_api_error(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
    sample_pubmed_esearch_responses: dict[str, dict[str, Any]],
) -> None:
    monkeypatch.setattr(ncbi, "get_settings", lambda: test_settings)
    monkeypatch.setattr(ncbi.time, "sleep", lambda _: None)

    def fake_get_json(url: str, params: dict[str, Any]) -> dict[str, Any]:
        assert params["db"] == "pubmed"
        return sample_pubmed_esearch_responses[params["term"]]

    monkeypatch.setattr(ncbi, "_get_json", fake_get_json)

    assert pubmed.fetch_pubmed_ids(["BRCA1", "TP53"]) == ["101", "102", "103"]

    monkeypatch.setattr(
        ncbi,
        "_get_json",
        lambda url, params: {"esearchresult": {"ERROR": "bad query"}},
    )
    with pytest.raises(RuntimeError, match="bad query"):
        pubmed.fetch_pubmed_ids(["BRCA1"])


def test_fetch_pubmed_summaries_merges_batches_and_handles_empty(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
    sample_esummary_batches: list[dict[str, Any]],
) -> None:
    monkeypatch.setattr(ncbi, "get_settings", lambda: test_settings)
    assert pubmed.fetch_pubmed_summaries([]) == {}

    monkeypatch.setattr(ncbi.time, "sleep", lambda _: None)
    batches = iter(sample_esummary_batches)

    def fake_get_json(url: str, params: dict[str, Any]) -> dict[str, Any]:
        assert params["db"] == "pubmed"
        return next(batches)

    monkeypatch.setattr(ncbi, "_get_json", fake_get_json)

    data = pubmed.fetch_pubmed_summaries([str(i) for i in range(201)])
    assert data["result"] == {
        "uids": ["101", "102", "103"],
        "101": {"uid": "101", "title": "BRCA1 variant 1"},
        "102": {"uid": "102", "title": "BRCA1/TP53 shared variant"},
        "103": {"uid": "103", "title": "TP53 variant 3"},
    }
    assert data["header"] == {"type": "esummary", "version": "0.3"}


def test_run_pubmed_ingestion_uploads_and_marks_failed_on_error(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
) -> None:
    sample_summary = {"header": {}, "result": {"uids": ["101", "102"]}}
    run_date = date(2026, 12, 16)

    monkeypatch.setattr(pubmed, "get_settings", lambda: test_settings)
    monkeypatch.setattr(ncbi, "get_settings", lambda: test_settings)
    monkeypatch.setattr(pubmed, "fetch_pubmed_ids", lambda queries, retmax=50: ["101", "102"])
    monkeypatch.setattr(pubmed, "fetch_pubmed_summaries", lambda ids: sample_summary)

    # 1. Happy path: uploads Bronze JSON and marks the audit run succeeded.
    fake_storage = FakeBronzeStorageClient(test_settings)
    fake_audit = FakeAuditLogger(test_settings.postgres_dsn, already_succeeded=False)
    monkeypatch.setattr(ncbi, "BronzeStorageClient", lambda settings: fake_storage)
    monkeypatch.setattr(ncbi, "AuditLogger", lambda dsn: fake_audit)

    pubmed.run_pubmed_ingestion(run_date)

    expected_key = "pubmed/dt=2026-12-16/articles.json"
    assert expected_key in fake_storage.uploaded
    assert fake_audit.succeeded_runs == [(1, 2)]
    assert fake_audit.failed_runs == []

    # 2. Failure path: upload error propagates and marks the audit run failed.
    failing_storage = FakeBronzeStorageClient(test_settings, should_fail=True)
    failing_audit = FakeAuditLogger(test_settings.postgres_dsn, already_succeeded=False)
    monkeypatch.setattr(ncbi, "BronzeStorageClient", lambda settings: failing_storage)
    monkeypatch.setattr(ncbi, "AuditLogger", lambda dsn: failing_audit)

    with pytest.raises(RuntimeError, match="Simulated S3 upload failure"):
        pubmed.run_pubmed_ingestion(run_date)

    assert failing_audit.succeeded_runs == []
    assert failing_audit.failed_runs == [(1, "Simulated S3 upload failure")]
