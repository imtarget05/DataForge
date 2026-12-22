"""Leakage-free daily revenue features derived from canonical booking events.

Each daily snapshot is built exclusively from canonical events whose
``event_time`` falls on or before the supplied ``as_of`` cutoff, so no future
event times can enter a training or holdout row. Output mirrors the Gold mart
grain: one row per (event_date, currency_code). The warehouse canonical table
stores current state, so this event-time filter cannot reconstruct historical
state before a later correction; strict point-in-time training over corrected
records still requires versioned CDC history.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timezone
from collections.abc import Mapping
from numbers import Integral

DAILY_FEATURE_COLUMNS = (
    'event_date', 'currency_code', 'revenue_cents', 'paid_bookings',
    'cancelled_bookings', 'source_events', 'snapshot_as_of',
)
SUPPORTED_CURRENCIES = frozenset({'USD', 'EUR'})
SUPPORTED_EVENT_TYPES = frozenset({'paid', 'cancelled'})
MAX_AMOUNT_CENTS = 2**63 - 1


def _as_utc(cutoff):
    if isinstance(cutoff, date) and not isinstance(cutoff, datetime):
        return datetime(cutoff.year, cutoff.month, cutoff.day, tzinfo=timezone.utc)
    if not isinstance(cutoff, datetime):
        raise ValueError('as_of_must_include_timezone')
    if cutoff.tzinfo is None or cutoff.utcoffset() is None:
        raise ValueError('as_of_must_include_timezone')
    return cutoff.astimezone(timezone.utc)


def _event_date(value) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    return value.astimezone(timezone.utc).date()


def build_daily_revenue_features(rows: list[dict], as_of) -> list[dict]:
    """Aggregate canonical booking revenue per event date on/before ``as_of``.

    Events strictly after ``as_of`` are excluded. Rows are sorted by
    (event_date, currency_code). ``revenue_cents`` sums paid events only;
    ``cancelled_bookings`` counts cancelled events; ``source_events`` counts
    every eligible event regardless of type.
    """
    cutoff = _as_utc(as_of)
    daily: dict[tuple[date, str], dict] = defaultdict(lambda: {
        'revenue_cents': 0, 'paid_bookings': 0, 'cancelled_bookings': 0,
        'source_events': 0,
    })
    for row in rows:
        event_time = row.get('event_time')
        if event_time is None:
            raise ValueError('missing_event_time')
        if isinstance(event_time, str):
            try:
                event_time = datetime.fromisoformat(event_time.replace('Z', '+00:00'))
            except ValueError:
                raise ValueError('invalid_event_time') from None
        if (not isinstance(event_time, datetime) or event_time.tzinfo is None or
                event_time.utcoffset() is None):
            raise ValueError('event_time_must_include_timezone')
        if event_time.astimezone(timezone.utc) > cutoff:
            continue
        event_type = row.get('event_type')
        if event_type not in SUPPORTED_EVENT_TYPES:
            raise ValueError('unsupported_event_type')
        amount_cents = row.get('amount_cents')
        if (isinstance(amount_cents, bool) or not isinstance(amount_cents, Integral) or
                amount_cents < 0 or amount_cents > MAX_AMOUNT_CENTS):
            raise ValueError('invalid_amount_cents')
        event_date = _event_date(event_time)
        currency = row.get('currency_code') or 'USD'
        if currency not in SUPPORTED_CURRENCIES:
            raise ValueError('unsupported_currency_code')
        key = (event_date, currency)
        bucket = daily[key]
        bucket['source_events'] += 1
        if event_type == 'paid':
            if bucket['revenue_cents'] > MAX_AMOUNT_CENTS - amount_cents:
                raise ValueError('daily_revenue_overflow')
            bucket['paid_bookings'] += 1
            bucket['revenue_cents'] += amount_cents
        elif event_type == 'cancelled':
            bucket['cancelled_bookings'] += 1
    result = []
    for (event_date, currency), bucket in sorted(daily.items()):
        result.append({
            'event_date': event_date.isoformat(), 'currency_code': currency,
            'revenue_cents': bucket['revenue_cents'], 'paid_bookings': bucket['paid_bookings'],
            'cancelled_bookings': bucket['cancelled_bookings'],
            'source_events': bucket['source_events'],
            'snapshot_as_of': cutoff.isoformat(),
        })
    return result


def load_daily_revenue_features(database_url: str, as_of) -> list[dict]:
    """Aggregate current canonical state under an event-time cutoff.

    This excludes tombstones and events after the cutoff, but does not provide
    a historical CDC snapshot if a later correction rewrote an older event.
    """
    if not database_url:
        raise ValueError('database_url_required')
    import psycopg2
    from psycopg2.extras import RealDictCursor
    cutoff = _as_utc(as_of if as_of is not None else datetime.now(timezone.utc))
    with psycopg2.connect(database_url) as connection, connection.cursor(
            cursor_factory=RealDictCursor) as cursor:
        # Keep the mutation-boundary check and row scan on one database
        # snapshot. Under READ COMMITTED, a correction committed between the
        # two SELECTs could pass the boundary check and then leak into rows.
        connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
        # This table is a mutable current-state sink, not an immutable event
        # history. A later correction or delete can rewrite what a historical
        # cutoff would have seen. Permit only a current-state snapshot whose
        # cutoff is at/after the latest canonical mutation; fail closed for
        # historical cutoffs instead of silently leaking the future state.
        cursor.execute('SELECT max(updated_at) AS latest_update FROM canonical_booking_events')
        boundary = cursor.fetchone()
        latest_update = boundary.get('latest_update') if isinstance(boundary, Mapping) else boundary[0]
        if latest_update is not None:
            if (not isinstance(latest_update, datetime) or latest_update.tzinfo is None or
                    latest_update.utcoffset() is None):
                raise RuntimeError('daily_forecast_snapshot_boundary_unavailable')
            if cutoff < latest_update.astimezone(timezone.utc):
                raise ValueError('daily_forecast_historical_snapshot_unavailable')
        cursor.execute(
            '''SELECT event_id, event_type, amount_cents, currency_code, event_time
               FROM canonical_booking_events
               WHERE NOT is_deleted AND event_time<=%s
               ORDER BY event_time, event_id''',
            (cutoff,))
        rows = [dict(row) for row in cursor.fetchall()]
    return build_daily_revenue_features(rows, cutoff)
