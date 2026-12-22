"""CDC snapshot acceptance, executed before the export transaction commits."""
import json
from pathlib import Path

CHECK_SQL = Path(__file__).with_name("scripts").joinpath("check_gold_contract.sql")


def validate_publication(cursor, start, end, keys, ids):
    # Reject type drift even when PostgreSQL would silently coerce values.
    cursor.execute("""WITH required(name, kind) AS (VALUES
        ('event_id','text'),('booking_id','text'),('event_type','text'),
        ('amount_cents','bigint'),('currency_code','text'),('is_deleted','boolean'),
        ('event_time','timestamptz'),('updated_at','timestamptz'),
        ('source_partition','integer'),('source_offset','bigint'))
        SELECT count(*) FROM required r WHERE NOT EXISTS (
            SELECT 1 FROM pg_attribute a WHERE a.attrelid='canonical_booking_events'::regclass
            AND a.attname=r.name AND NOT a.attisdropped AND a.atttypid=r.kind::regtype)""")
    if cursor.fetchone()[0]:
        raise ValueError("gold_source_schema_mismatch")
    scope = json.dumps(dict(start=start, end=end, keys=sorted(keys), ids=ids)) if start else ''
    cursor.execute("SELECT set_config('dataforge.replay_scope', %s, true)", (scope,))
    cursor.execute(CHECK_SQL.read_text(encoding="utf-8"))
    facts, grains, fact_diff, gold_diff, missing, invalid, watermark, old_rows = cursor.fetchone()
    if any((fact_diff, gold_diff, missing, invalid)):
        raise ValueError("gold_reconciliation_failed")
    cursor.execute("""CREATE TABLE IF NOT EXISTS cdc_gold_publications (
        publication_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        contract_version text NOT NULL, grain text NOT NULL, lineage text[] NOT NULL,
        source_watermark timestamptz, first_day date, last_day date,
        facts bigint NOT NULL, grains bigint NOT NULL, has_old_rows_24h boolean NOT NULL
    )""")
    cursor.execute("""ALTER TABLE cdc_gold_publications
        ADD COLUMN IF NOT EXISTS replay_start date, ADD COLUMN IF NOT EXISTS replay_end date""")
    cursor.execute("""INSERT INTO cdc_gold_publications
        (contract_version,grain,lineage,source_watermark,first_day,last_day,facts,grains,has_old_rows_24h,replay_start,replay_end)
        SELECT 'cdc-gold-v1','utc_date,currency_code',
        ARRAY['canonical_booking_events','cdc_fact_booking_state','cdc_gold_daily_revenue'],
        %s,min(event_date),max(event_date),%s,%s,%s,%s,%s FROM cdc_gold_daily_revenue
        WHERE %s::date IS NULL OR (event_date,currency_code) IN (
            SELECT (pair->>0)::date,pair->>1 FROM jsonb_array_elements(%s::jsonb) AS pair)""",
        (watermark, facts, grains, old_rows, start or None, end or None,
         start or None, json.dumps(sorted(keys)) if start else '[]'))
