"""Provision/migrate the durable pipeline-run ledger outside request handling."""
from __future__ import annotations

import os
import psycopg2

url = os.environ.get('DATAFORGE_DATABASE_URL')
if not url:
    raise SystemExit('Set DATAFORGE_DATABASE_URL')
with psycopg2.connect(url) as connection, connection.cursor() as cursor:
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS data_pipeline_runs (
            run_id uuid PRIMARY KEY,
            idempotency_key text NOT NULL UNIQUE,
            request_hash text NOT NULL,
            pipeline_name text NOT NULL,
            status text NOT NULL CHECK (status IN ('running','succeeded','failed')),
            requested_by_hash text NOT NULL,
            started_at timestamptz NOT NULL DEFAULT now(),
            finished_at timestamptz,
            exit_code integer,
            failure_kind text
        )
    """)
    cursor.execute('ALTER TABLE data_pipeline_runs DROP CONSTRAINT IF EXISTS data_pipeline_runs_pipeline_name_check')
    cursor.execute("ALTER TABLE data_pipeline_runs ADD CONSTRAINT data_pipeline_runs_pipeline_name_check CHECK (pipeline_name IN ('transport_revenue','cdc_revenue_mart'))")
    cursor.execute('ALTER TABLE data_pipeline_runs ADD COLUMN IF NOT EXISTS failure_kind text')
print('data_pipeline_runs pipeline allowlist and failure diagnostics migrated')
