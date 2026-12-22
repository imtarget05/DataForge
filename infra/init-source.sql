CREATE DATABASE dataforge_warehouse OWNER dataforge;

\connect dataforge
CREATE TABLE IF NOT EXISTS public.booking_events (
  event_id text PRIMARY KEY,
  booking_id text NOT NULL,
  event_type text NOT NULL CHECK (event_type IN ('paid', 'cancelled')),
  amount_cents bigint NOT NULL CHECK (amount_cents >= 0),
  currency_code text NOT NULL DEFAULT 'USD' CHECK (currency_code IN ('USD', 'EUR')),
  event_time timestamptz NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE public.booking_events REPLICA IDENTITY FULL;

\connect dataforge_warehouse
CREATE TABLE IF NOT EXISTS public.raw_cdc_events (
  topic text NOT NULL,
  partition_id integer NOT NULL,
  kafka_offset bigint NOT NULL,
  event_key jsonb,
  payload jsonb,
  operation text,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (topic, partition_id, kafka_offset)
);
CREATE TABLE IF NOT EXISTS public.canonical_booking_events (
  event_id text PRIMARY KEY,
  booking_id text,
  event_type text,
  amount_cents bigint,
  currency_code text NOT NULL DEFAULT 'USD' CHECK (currency_code IN ('USD', 'EUR')),
  event_time timestamptz,
  is_deleted boolean NOT NULL DEFAULT false,
  source_partition integer NOT NULL,
  source_offset bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS public.canonical_booking_event_versions (
  topic text NOT NULL,
  partition_id integer NOT NULL,
  kafka_offset bigint NOT NULL,
  event_id text NOT NULL,
  booking_id text,
  event_type text,
  amount_cents bigint,
  currency_code text NOT NULL DEFAULT 'USD' CHECK (currency_code IN ('USD', 'EUR')),
  event_time timestamptz,
  is_deleted boolean NOT NULL DEFAULT false,
  visible_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (topic, partition_id, kafka_offset)
);
CREATE INDEX IF NOT EXISTS canonical_booking_event_versions_event_visible_idx
  ON public.canonical_booking_event_versions(event_id, visible_at DESC, partition_id DESC, kafka_offset DESC);
CREATE INDEX IF NOT EXISTS canonical_booking_event_versions_booking_event_idx
  ON public.canonical_booking_event_versions(booking_id, event_id, visible_at DESC);
CREATE TABLE IF NOT EXISTS public.booking_feature_history_migrations (
  migration_name text PRIMARY KEY,
  completed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS public.cdc_quarantine_events (
  topic text NOT NULL,
  partition_id integer NOT NULL,
  kafka_offset bigint NOT NULL,
  reason text NOT NULL,
  payload jsonb,
  quarantined_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (topic, partition_id, kafka_offset)
);
