"""PostgreSQL ingestion run logger and SHA-256 checksum helpers."""

from __future__ import annotations

from datetime import date
from hashlib import sha256
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self

import psycopg

if TYPE_CHECKING:
    from psycopg import Connection

RunStatus = Literal["started", "succeeded", "skipped", "failed"]


def compute_sha256(payload: bytes) -> str:
    # Return the 64-character lowercase hex SHA-256 digest of payload.
    return sha256(payload).hexdigest()


class AuditLogger:
    """Tracks ingestion runs and idempotency checksums in meta.ingestion_runs."""

    def __init__(self, dsn: str, conn: Connection[Any] | None = None) -> None:
        # Store DSN, optional injected conn, and whether this instance owns conn.
        self.dsn = dsn
        self.conn = conn
        self.own_conn = conn is None

    def __enter__(self) -> Self:
        # Open connection if needed and return self.
        if self.conn is None:
            self.conn = psycopg.connect(self.dsn)

        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        # Commit/rollback if needed and close owned connection.
        try:
            if self.own_conn and self.conn is not None:
                if exc_type is None:
                    self.conn.commit()
                else:
                    self.conn.rollback()

        finally:
            self.close()

    def close(self) -> None:
        # Close the PostgreSQL connection if opened by this AuditLogger.
        if self.own_conn and self.conn is not None:
            self.conn.close()
            self.conn = None

    def has_succeeded_run(
        self,
        source_name: str,
        partition_date: date,
        sha256_checksum: str,
    ) -> bool:
        # Query meta.ingestion_runs for a 'succeeded' row matching
        # (source_name, partition_date, sha256_checksum).

        conn = self._require_conn()

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM meta.ingestion_runs
                WHERE status = 'succeeded'
                AND source_name = %s
                AND partition_date = %s
                AND sha256_checksum = %s
                LIMIT 1;
                """,
                (source_name, partition_date, sha256_checksum),
            )

            return cur.fetchone() is not None

    def start_run(
        self,
        source_name: str,
        partition_date: date,
        object_key: str,
        sha256_checksum: str,
        row_count: int = 0,
    ) -> int:
        # Insert a 'started' row into meta.ingestion_runs and return run_id.
        # Handle ON CONFLICT (source_name, partition_date, sha256_checksum) so retries
        # of 'failed'/'started' runs reset status/timestamps without touching 'succeeded'.
        conn = self._require_conn()

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO meta.ingestion_runs (
                    source_name, 
                    partition_date, 
                    object_key, 
                    sha256_checksum, 
                    row_count, 
                    status,
                    started_at
                )
                VALUES (%s, %s, %s, %s, %s, 'started', DEFAULT)
                ON CONFLICT (source_name, partition_date, sha256_checksum) 
                DO UPDATE SET 
                    status = 'started',
                    object_key = EXCLUDED.object_key,
                    row_count = EXCLUDED.row_count,
                    started_at = NOW(),
                    finished_at = NULL,
                    error_message = NULL
                WHERE meta.ingestion_runs.status <> 'succeeded' 
                RETURNING run_id;
                """,
                (source_name, partition_date, object_key, sha256_checksum, row_count),
            )

            row = cur.fetchone()
            if row is None:
                raise RuntimeError("The conflict hit an already succeeded row")

            if self.own_conn:
                conn.commit()
            return int(row[0])

    def mark_succeeded(self, run_id: int, row_count: int) -> None:
        # Set status='succeeded', row_count, error_message=NULL, finished_at=NOW()
        # for run_id.
        self._mark_helper(
            """
            UPDATE meta.ingestion_runs
            SET
                status = 'succeeded',
                row_count = %s,
                error_message = NULL,
                finished_at = NOW()
            WHERE meta.ingestion_runs.run_id = %s;
            """,
            (row_count, run_id),
        )

    def mark_skipped(self, run_id: int) -> None:
        # Set status='skipped' and finished_at=NOW() for run_id.
        self._mark_helper(
            """
            UPDATE meta.ingestion_runs
            SET
                status = 'skipped',
                finished_at = NOW()
            WHERE meta.ingestion_runs.run_id = %s;
            """,
            (run_id,),
        )

    def mark_failed(self, run_id: int, error_message: str) -> None:
        # Set status='failed', error_message, and finished_at=NOW() for run_id.
        self._mark_helper(
            """
            UPDATE meta.ingestion_runs
            SET
                status = 'failed',
                error_message = %s,
                finished_at = NOW()
            WHERE meta.ingestion_runs.run_id = %s;
            """,
            (error_message, run_id),
        )

    def _require_conn(self) -> Connection[Any]:
        # Helper function to check that conn exists
        if self.conn is None:
            raise RuntimeError("AuditLogger is not connected; use a 'with' block or pass conn.")
        else:
            return self.conn

    def _mark_helper(self, sql: str, params: tuple[Any, ...]) -> None:
        # Helper function to connect, execute query, then check if run_id existed
        conn = self._require_conn()
        with conn.cursor() as cur:
            cur.execute(sql, params)

            if cur.rowcount == 0:
                raise ValueError("run_id not found.")

            if self.own_conn:
                conn.commit()
