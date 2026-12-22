"""Offline materialization of the versioned point-in-time booking feature contract."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from collections.abc import Mapping

from analytics_server import _aggregate_booking_feature_rows

FEATURE_VERSION = 'booking-history-v1'
FEATURE_COLUMNS = ('paid_event_count', 'cancelled_event_count', 'paid_amount_cents',
                   'currency_code', 'multiple_currencies', 'event_age_days', 'first_event_at', 'last_event_at')


def select_visible_event_versions(rows: list[dict], as_of: datetime) -> list[dict]:
    """Select the latest accepted version of each event visible at a cutoff."""
    if not any('visible_at' in row for row in rows):
        return rows
    latest: dict[str, dict] = {}
    for row in rows:
        event_id = row.get('event_id')
        visible_at = row.get('visible_at')
        topic = row.get('topic')
        partition = row.get('source_partition')
        offset = row.get('source_offset')
        if (not isinstance(event_id, str) or not event_id or
                not isinstance(visible_at, datetime) or visible_at.tzinfo is None or
                visible_at.utcoffset() is None or type(partition) is not int or
                type(offset) is not int or offset < 0 or
                ('topic' in row and (not isinstance(topic, str) or not topic))):
            raise ValueError('invalid_booking_event_version')
        if visible_at > as_of:
            continue
        current = latest.get(event_id)
        if current is None or visible_at > current['visible_at']:
            latest[event_id] = row
            continue
        if visible_at == current['visible_at']:
            if (topic != current.get('topic') or
                    partition != current['source_partition']):
                raise ValueError('booking_event_version_order_ambiguous')
            if offset > current['source_offset']:
                latest[event_id] = row
    return list(latest.values())


def visible_feature_versions_query(as_of: datetime, booking_id: str | None = None) -> tuple[str, tuple]:
    """Return a bounded-to-cutoff query over accepted immutable CDC versions."""
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError('as_of_must_include_timezone')
    if booking_id is None:
        return ('''SELECT event_id,booking_id,event_type,amount_cents,currency_code,event_time,
                         is_deleted,visible_at,partition_id AS source_partition,
                         kafka_offset AS source_offset
                    FROM canonical_booking_event_versions
                   WHERE visible_at<=%s
                   ORDER BY event_id,visible_at,partition_id,kafka_offset''', (as_of,))
    return ('''WITH target_event_ids AS (
                SELECT DISTINCT event_id FROM canonical_booking_event_versions WHERE booking_id=%s
              )
              SELECT v.event_id,v.booking_id,v.event_type,v.amount_cents,v.currency_code,
                     v.event_time,v.is_deleted,v.visible_at,
                     v.partition_id AS source_partition,v.kafka_offset AS source_offset
                FROM canonical_booking_event_versions v
                JOIN target_event_ids t USING (event_id)
               WHERE v.visible_at<=%s
               ORDER BY v.event_id,v.visible_at,v.partition_id,v.kafka_offset''',
            (booking_id, as_of))


def require_feature_history_coverage(cursor, as_of: datetime) -> None:
    """Reject cutoffs earlier than the accepted-version history/backfill boundary."""
    cursor.execute('''SELECT completed_at FROM booking_feature_history_migrations
                       WHERE migration_name='backfill_current_canonical_v1' ''')
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError('feature_history_unavailable')
    started_at = row['completed_at'] if isinstance(row, dict) else row[0]
    if not isinstance(started_at, datetime) or started_at.tzinfo is None or started_at.utcoffset() is None:
        raise RuntimeError('feature_history_unavailable')
    if as_of < started_at:
        raise ValueError('feature_history_not_available_for_as_of')


def build_feature_dataset_rows(rows: list[dict], as_of: datetime | Mapping[str, datetime]) -> list[dict]:
    """Build one offline point-in-time row per booking using either a shared or per-row cutoff."""
    if isinstance(as_of, datetime) and (as_of.tzinfo is None or as_of.utcoffset() is None):
        raise ValueError('as_of_must_include_timezone')
    if not isinstance(as_of, (datetime, Mapping)):
        raise ValueError('as_of_must_include_timezone')
    booking_ids = sorted({row.get('booking_id') for row in rows
                          if isinstance(row, dict) and isinstance(row.get('booking_id'), str)
                          and row.get('booking_id')})
    result = []
    visible_by_cutoff: dict[datetime, dict[str, list[dict]]] = {}
    for booking_id in booking_ids:
        cutoff = as_of.get(booking_id) if isinstance(as_of, Mapping) else as_of
        if (not isinstance(cutoff, datetime) or cutoff.tzinfo is None or
                cutoff.utcoffset() is None):
            raise ValueError('as_of_must_include_timezone')
        if cutoff not in visible_by_cutoff:
            grouped: dict[str, list[dict]] = defaultdict(list)
            for row in select_visible_event_versions(rows, cutoff):
                row_booking_id = row.get('booking_id')
                if isinstance(row_booking_id, str) and row_booking_id:
                    grouped[row_booking_id].append(row)
            visible_by_cutoff[cutoff] = grouped
        booking_rows = visible_by_cutoff[cutoff].get(booking_id, [])
        snapshot = _aggregate_booking_feature_rows(booking_id, booking_rows, cutoff)
        if snapshot is None:
            continue
        result.append({'booking_id': booking_id, 'snapshot_as_of': snapshot['snapshot_as_of'],
                       'feature_version': snapshot['feature_version'], **snapshot['features']})
    return result


def load_feature_dataset(database_url: str, as_of: datetime | None = None) -> list[dict]:
    """Read canonical events and produce offline rows with the online feature definition."""
    if not database_url:
        raise ValueError('database_url_required')
    as_of = as_of or datetime.now(timezone.utc)
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError('as_of_must_include_timezone')
    import psycopg2
    from psycopg2.extras import RealDictCursor
    query, params = visible_feature_versions_query(as_of)
    with psycopg2.connect(database_url) as connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
        require_feature_history_coverage(cursor, as_of)
        cursor.execute(query, params)
        rows = [dict(row) for row in cursor.fetchall()]
    return build_feature_dataset_rows(rows, as_of)
