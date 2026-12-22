"""Reads ClinVar and PubMed JSON files from MinIO and loads each record
into `raw.clinvar_variants` and `raw.pubmed_articles` (storing the raw
JSON in a `JSONB` column plus `partition_date` and `loaded_at`)."""

import json

import psycopg
from psycopg.types.json import Jsonb

from variantvault.config import get_settings
from variantvault.storage import BronzeStorageClient

# Keep DDL idempotent here because init.sql only runs on first boot of an empty volume
# and i already have the volume open.
CREATE_RAW_TABLES_SQL = """
    CREATE TABLE IF NOT EXISTS raw.clinvar_variants (
        uid             TEXT NOT NULL,
        partition_date  DATE NOT NULL,              -- e.g., '2026-12-14'
        object_key      TEXT NOT NULL,              
        payload         JSONB NOT NULL,
        loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (uid, partition_date)
    );

    CREATE TABLE IF NOT EXISTS raw.pubmed_articles (
        uid             TEXT NOT NULL,
        partition_date  DATE NOT NULL,              -- e.g., '2026-12-14'
        object_key      TEXT NOT NULL,              
        payload         JSONB NOT NULL,
        loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (uid, partition_date)
    );
"""

# Filter status='succeeded' so stuck 'started' rows (finished_at IS NULL) can't outrank them.
GET_LATEST_RUNS_SQL = """
    WITH ranked AS (
        SELECT 
            object_key, 
            partition_date,
            source_name,
            ROW_NUMBER() OVER (
                PARTITION BY source_name
                ORDER BY partition_date DESC, finished_at DESC
            ) AS rn
        FROM meta.ingestion_runs
        WHERE status = 'succeeded'
    )

    SELECT object_key, partition_date, source_name
    FROM ranked
    WHERE rn = 1;
"""

# DO UPDATE refreshes same-day rows when a newer checksum succeeds later the same day.
UPSERT_CLINVAR_SQL = """
    INSERT INTO raw.clinvar_variants (
        uid,
        partition_date,              
        object_key,
        payload
    )
    VALUES (%s, %s, %s, %s)
    ON CONFLICT (uid, partition_date) 
    DO UPDATE SET
        object_key = EXCLUDED.object_key,
        payload = EXCLUDED.payload,
        loaded_at = NOW();
"""

# DO UPDATE refreshes same-day rows when a newer checksum succeeds later the same day.
UPSERT_PUBMED_SQL = """
    INSERT INTO raw.pubmed_articles (
        uid,
        partition_date,              
        object_key,
        payload
    )
    VALUES (%s, %s, %s, %s)
    ON CONFLICT (uid, partition_date) 
    DO UPDATE SET
        object_key = EXCLUDED.object_key,
        payload = EXCLUDED.payload,
        loaded_at = NOW();
"""

BY_SOURCE = {"clinvar": UPSERT_CLINVAR_SQL, "pubmed": UPSERT_PUBMED_SQL}


def load_raw() -> None:
    # Get the latest runs from meta.ingestion and upsert that data into raw tables
    settings = get_settings()
    with psycopg.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_RAW_TABLES_SQL)

            cur.execute(GET_LATEST_RUNS_SQL)
            rows = cur.fetchall()

            storage = BronzeStorageClient(settings)

            for object_key, partition_date, source_name in rows:
                raw_bytes = storage.download_bytes(object_key)
                data = json.loads(raw_bytes.decode("utf-8"))

                # Empty extracts store {} in Bronze; default safely to [].
                for uid in data.get("result", {}).get("uids", []):
                    payload = Jsonb(data["result"][uid])
                    params = (uid, partition_date, object_key, payload)

                    sql = BY_SOURCE.get(source_name)
                    if sql is None:
                        raise ValueError(f"Unsupported source_name: {source_name!r}")

                    cur.execute(sql, params)


if __name__ == "__main__":
    load_raw()
