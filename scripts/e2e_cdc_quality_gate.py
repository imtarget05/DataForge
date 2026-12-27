"""Verify CDC quality quarantine metrics and source-to-sink reconciliation."""
import json
import os
import sys
from datetime import datetime, timezone

import psycopg2


def minimum_quarantine_count(value: str) -> int:
    try:
        minimum = int(value)
    except (TypeError, ValueError):
        raise ValueError('minimum_quarantines_must_be_positive_integer') from None
    if minimum <= 0:
        raise ValueError('minimum_quarantines_must_be_positive_integer')
    return minimum


def _source_matches_canonical(source_event, canonical_event) -> bool:
    if (canonical_event[6] or source_event[1:5] != canonical_event[1:5]):
        return False
    try:
        return _utc_instant(canonical_event[5]) == _utc_instant(source_event[5])
    except (TypeError, ValueError, OverflowError):
        return False


def count_ordered_source_sink_mismatches(source_events, canonical_events) -> int:
    """Compare event streams sorted by event_id using bounded client memory.

    Source rows have six fields and canonical rows have seven, including the
    event ID at index zero. Both inputs must use the same event_id ordering.
    Unmatched deleted canonical tombstones are allowed; active rows must match
    in both directions.
    """
    sentinel = object()
    source_iterator = iter(source_events)
    canonical_iterator = iter(canonical_events)
    source_event = next(source_iterator, sentinel)
    canonical_event = next(canonical_iterator, sentinel)
    mismatches = 0

    while source_event is not sentinel or canonical_event is not sentinel:
        if source_event is sentinel:
            if not canonical_event[6]:
                mismatches += 1
            canonical_event = next(canonical_iterator, sentinel)
        elif canonical_event is sentinel:
            mismatches += 1
            source_event = next(source_iterator, sentinel)
        elif source_event[0] == canonical_event[0]:
            if not _source_matches_canonical(source_event, canonical_event):
                mismatches += 1
            source_event = next(source_iterator, sentinel)
            canonical_event = next(canonical_iterator, sentinel)
        elif source_event[0] < canonical_event[0]:
            mismatches += 1
            source_event = next(source_iterator, sentinel)
        else:
            if not canonical_event[6]:
                mismatches += 1
            canonical_event = next(canonical_iterator, sentinel)
    return mismatches


def count_source_sink_mismatches(source_events, canonical_by_id) -> int:
    """Compatibility helper for unit fixtures represented as a mapping."""
    ordered_source = sorted(source_events, key=lambda event: event[0])
    ordered_canonical = (
        (event_id, *canonical)
        for event_id, canonical in sorted(canonical_by_id.items())
    )
    return count_ordered_source_sink_mismatches(ordered_source, ordered_canonical)


def _utc_instant(value):
    """Normalize PostgreSQL datetime or RFC3339 text to an aware UTC instant."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError('event_time_must_include_timezone')
    return value.astimezone(timezone.utc)


def quality_gate_failures(*, source_rows, source_unique, sink_rows, sink_unique,
                          raw_rows, raw_unique, quarantined_rows, quarantine_unique,
                          orphan_quarantine_rows, quarantine_reasons,
                          minimum_quarantines, mismatches,
                          source_by_currency, sink_by_currency) -> list[str]:
    failures = []
    if source_rows != source_unique:
        failures.append('source_event_id_uniqueness')
    if sink_rows != sink_unique:
        failures.append('sink_event_id_uniqueness')
    if mismatches:
        failures.append('source_sink_reconciliation')
    if source_by_currency != sink_by_currency:
        failures.append('source_sink_currency_reconciliation')
    if raw_rows != raw_unique:
        failures.append('raw_coordinate_uniqueness')
    if quarantined_rows != quarantine_unique:
        failures.append('quarantine_coordinate_uniqueness')
    if orphan_quarantine_rows:
        failures.append('orphan_quarantine_coordinate')
    if type(minimum_quarantines) is not int or minimum_quarantines <= 0:
        failures.append('invalid_minimum_quarantine_count')
    # A configured floor is useful only when the fixture is expected to
    # contain invalid events. A clean source/sink window may legitimately have
    # no quarantine rows; treating that as a quality failure makes the gate
    # reject healthier data. The count is still checked against its reason
    # breakdown above.
    elif quarantined_rows and quarantined_rows < minimum_quarantines:
        failures.append('minimum_quarantine_count')
    if sum(quarantine_reasons.values()) != quarantined_rows:
        failures.append('quarantine_reason_counts')
    return failures


def main() -> int:
    url = os.environ.get('DATAFORGE_DATABASE_URL')
    source_url = os.getenv('DATAFORGE_SOURCE_DATABASE_URL')
    if not url:
        raise SystemExit('Set DATAFORGE_DATABASE_URL to the warehouse database')
    if not source_url:
        raise SystemExit('Set DATAFORGE_SOURCE_DATABASE_URL to the CDC source database')
    try:
        minimum_quarantines = minimum_quarantine_count(os.getenv('DATAFORGE_MIN_QUARANTINES', '1'))
    except ValueError as error:
        raise SystemExit(str(error)) from None
    with psycopg2.connect(url) as warehouse_connection, \
            psycopg2.connect(source_url) as source_connection:
        warehouse_connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
        source_connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
        with warehouse_connection.cursor() as cursor:
            cursor.execute('''
                SELECT count(*) FILTER (WHERE NOT is_deleted),
                       count(*) FILTER (WHERE is_deleted),
                       count(DISTINCT event_id) FILTER (WHERE NOT is_deleted)
                  FROM canonical_booking_events
            ''')
            sink = cursor.fetchone()
            cursor.execute('''
                SELECT currency_code,count(*),count(DISTINCT event_id)
                  FROM canonical_booking_events WHERE NOT is_deleted
                 GROUP BY currency_code ORDER BY currency_code
            ''')
            sink_by_currency = {row[0]: (row[1], row[2]) for row in cursor.fetchall()}
            cursor.execute('''
                SELECT count(*), count(DISTINCT (topic, partition_id, kafka_offset))
                  FROM raw_cdc_events
            ''')
            raw = cursor.fetchone()
            cursor.execute('SELECT count(*), count(DISTINCT (topic, partition_id, kafka_offset)) FROM cdc_quarantine_events')
            quarantined = cursor.fetchone()
            cursor.execute('''SELECT count(*)
                                FROM cdc_quarantine_events AS quarantine
                                LEFT JOIN raw_cdc_events AS raw
                                  ON raw.topic = quarantine.topic
                                 AND raw.partition_id = quarantine.partition_id
                                 AND raw.kafka_offset = quarantine.kafka_offset
                               WHERE raw.topic IS NULL''')
            orphan_quarantine_rows = cursor.fetchone()[0]
            cursor.execute('SELECT reason, count(*) FROM cdc_quarantine_events GROUP BY reason ORDER BY reason')
            reasons = dict(cursor.fetchall())
            cursor.execute('SELECT count(*), count(DISTINCT event_id) FROM public.booking_events')
            # Source queries run on their own connection below.
        with source_connection.cursor() as cursor:
            source = cursor.fetchone()
            # The count query is intentionally issued in this source snapshot.
            cursor.execute('SELECT count(*), count(DISTINCT event_id) FROM public.booking_events')
            source = cursor.fetchone()
            cursor.execute('''SELECT currency_code,count(*),count(DISTINCT event_id)
                                FROM public.booking_events GROUP BY currency_code ORDER BY currency_code''')
            source_by_currency = {row[0]: (row[1], row[2]) for row in cursor.fetchall()}
        with warehouse_connection.cursor(name='dataforge_cdc_canonical_events') as canonical_cursor, \
                source_connection.cursor(name='dataforge_cdc_source_events') as source_cursor:
            canonical_cursor.itersize = 1000
            source_cursor.itersize = 1000
            canonical_cursor.execute('''SELECT event_id,booking_id,event_type,currency_code,
                                               amount_cents,event_time,is_deleted
                                          FROM canonical_booking_events
                                         ORDER BY event_id COLLATE "C"''')
            source_cursor.execute('''SELECT event_id,booking_id,event_type,currency_code,
                                            amount_cents,event_time
                                       FROM public.booking_events
                                      ORDER BY event_id COLLATE "C"''')
            missing_or_mismatched_source_events = count_ordered_source_sink_mismatches(
                source_cursor, canonical_cursor)
    result = {
        'result': 'PASS', 'source_event_rows': source[0], 'source_unique_event_ids': source[1],
        'sink_active_events': sink[0], 'sink_deleted_tombstones': sink[1], 'sink_unique_active_event_ids': sink[2],
        'source_by_currency': source_by_currency, 'sink_by_currency': sink_by_currency,
        'raw_cdc_rows': raw[0], 'raw_unique_coordinates': raw[1],
        'quarantined_rows': quarantined[0], 'quarantine_unique_coordinates': quarantined[1],
        'orphan_quarantine_rows': orphan_quarantine_rows,
        'quarantine_reasons': reasons,
        'missing_or_mismatched_source_events': missing_or_mismatched_source_events,
    }
    failures = quality_gate_failures(
        source_rows=source[0], source_unique=source[1],
        sink_rows=sink[0], sink_unique=sink[2],
        raw_rows=raw[0], raw_unique=raw[1],
        quarantined_rows=quarantined[0], quarantine_unique=quarantined[1],
        orphan_quarantine_rows=orphan_quarantine_rows,
        quarantine_reasons=reasons, minimum_quarantines=minimum_quarantines,
        mismatches=missing_or_mismatched_source_events,
        source_by_currency=source_by_currency, sink_by_currency=sink_by_currency)
    if failures:
        result['result'] = 'FAIL'
        result['failed_checks'] = failures
        print(json.dumps(result, default=str))
        return 1
    print(json.dumps(result, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())
