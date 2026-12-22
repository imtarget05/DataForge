import pandas as pd
import os
import hashlib
from numbers import Integral
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

FIXTURE = 'fixtures/booking_events.csv'
MAX_AMOUNT_CENTS = 2**63 - 1
CDC_SQL = '''
CREATE TABLE IF NOT EXISTS booking_event_cdc (
    event_id text PRIMARY KEY,
    booking_id text NOT NULL,
    event_type text NOT NULL,
    amount_cents bigint NOT NULL CHECK (amount_cents >= 0),
    currency_code text NOT NULL DEFAULT 'USD' CHECK (currency_code IN ('USD', 'EUR')),
    event_time timestamptz NOT NULL,
    source_lsn bigserial UNIQUE
)
'''
REJECT_SQL = '''
CREATE TABLE IF NOT EXISTS booking_event_rejects (
    fingerprint text PRIMARY KEY,
    event_id text,
    reject_reasons text NOT NULL,
    payload jsonb NOT NULL,
    rejected_at timestamptz NOT NULL DEFAULT now()
)
'''

def validate_events(frame):
    """Return valid rows and rejected rows with stable, non-sensitive reasons."""
    import pandas as pd
    required = ['event_id', 'booking_id', 'event_type', 'amount_cents', 'currency_code', 'event_time']
    missing = [name for name in required if name not in frame.columns]
    if missing:
        raise ValueError(f'missing required columns: {missing}')
    data = frame[required].copy()
    reasons = [[] for _ in range(len(data))]
    for idx, row in enumerate(data.itertuples(index=False)):
        if _missing_scalar(row.event_id) or (isinstance(row.event_id, str) and not row.event_id.strip()):
            reasons[idx].append('missing_event_id')
        elif not isinstance(row.event_id, str):
            reasons[idx].append('invalid_event_id')
        if _missing_scalar(row.booking_id) or (isinstance(row.booking_id, str) and not row.booking_id.strip()):
            reasons[idx].append('missing_booking_id')
        elif not isinstance(row.booking_id, str):
            reasons[idx].append('invalid_booking_id')
        if not isinstance(row.event_type, str) or row.event_type not in ('booking.paid.v1', 'booking.cancelled.v1'):
            reasons[idx].append('unsupported_event_type')
        if not isinstance(row.currency_code, str) or row.currency_code not in ('USD', 'EUR'):
            reasons[idx].append('invalid_currency_code')
        try:
            if pd.api.types.is_bool(row.amount_cents):
                raise ValueError('boolean_amount')
            amount = int(row.amount_cents)
            if amount < 0: reasons[idx].append('negative_amount')
            if not isinstance(row.amount_cents, Integral) and float(row.amount_cents) != amount:
                reasons[idx].append('non_integer_amount')
            if amount > MAX_AMOUNT_CENTS:
                reasons[idx].append('amount_out_of_range')
        except (TypeError, ValueError, OverflowError): reasons[idx].append('invalid_amount')
        if _missing_scalar(row.event_time):
            reasons[idx].append('missing_event_time')
        elif not pd.api.types.is_scalar(row.event_time):
            reasons[idx].append('invalid_event_time')
        elif isinstance(row.event_time, (bool, int, float)):
            reasons[idx].append('invalid_event_time')
        else:
            try:
                event_time = pd.Timestamp(row.event_time)
                if pd.isna(event_time) or event_time.tzinfo is None:
                    reasons[idx].append('invalid_event_time')
            except (TypeError, ValueError, OverflowError):
                reasons[idx].append('invalid_event_time')
    groupable = data.loc[
        data['booking_id'].map(lambda value: isinstance(value, str)) &
        data['currency_code'].map(lambda value: isinstance(value, str))
    ]
    currencies_by_booking = groupable.groupby('booking_id')['currency_code'].nunique()
    mixed_bookings = set(currencies_by_booking[currencies_by_booking > 1].index)
    for idx, booking_id in enumerate(data['booking_id']):
        if isinstance(booking_id, str) and booking_id in mixed_bookings:
            reasons[idx].append('mixed_currency_for_booking')
    rejected = data.loc[[bool(reason) for reason in reasons]].copy()
    rejected['reject_reasons'] = [';'.join(reasons[i]) for i in range(len(reasons)) if reasons[i]]
    valid = data.loc[[not reason for reason in reasons]].copy()
    valid['amount_cents'] = pd.to_numeric(valid['amount_cents'], errors='raise').astype('int64')
    return valid, rejected


def _missing_scalar(value) -> bool:
    return bool(pd.isna(value)) if pd.api.types.is_scalar(value) else False

@data_loader
def load_booking_events(**kwargs):
    """Read an idempotent PostgreSQL event ledger, or the checked-in fixture.

    `DATAFORGE_DATABASE_URL` enables an idempotent PostgreSQL event ledger.
    This loader imports the checked fixture; external CDC producers can append
    to the same schema. The returned snapshot makes downstream mart rebuilds
    deterministic after empty/replay runs.
    """
    database_url = os.getenv('DATAFORGE_DATABASE_URL')
    if not database_url:
        frame = pd.read_csv(FIXTURE, parse_dates=['event_time'],
                            dtype={'event_id': 'string', 'booking_id': 'string'})
        valid, rejected = validate_events(frame)
        kwargs['quality_rejects'] = rejected
        return valid

    import psycopg2
    from psycopg2.extras import execute_values

    frame = pd.read_csv(FIXTURE, parse_dates=['event_time'],
                        dtype={'event_id': 'string', 'booking_id': 'string'})
    valid, rejected = validate_events(frame)
    kwargs['quality_rejects'] = rejected
    records = [
        (r.event_id, r.booking_id, r.event_type, int(r.amount_cents), r.currency_code, r.event_time.to_pydatetime())
        for r in valid.itertuples(index=False)
    ]
    with psycopg2.connect(database_url) as connection:
        connection.set_session(isolation_level='REPEATABLE READ')
        with connection.cursor() as cursor:
            cursor.execute(CDC_SQL)
            cursor.execute(REJECT_SQL)
            if not rejected.empty:
                from psycopg2.extras import Json
                for row in rejected.to_dict(orient='records'):
                    payload = {key: (value.isoformat() if hasattr(value, 'isoformat') else None if pd.isna(value) else value) for key, value in row.items() if key != 'reject_reasons'}
                    fingerprint = hashlib.sha256((str(payload) + row['reject_reasons']).encode()).hexdigest()
                    cursor.execute('''INSERT INTO booking_event_rejects(fingerprint,event_id,reject_reasons,payload)
                                      VALUES (%s,%s,%s,%s) ON CONFLICT (fingerprint) DO NOTHING''',
                                   (fingerprint, None if pd.isna(row['event_id']) else str(row['event_id']), row['reject_reasons'], Json(payload)))
            execute_values(
                cursor,
                '''INSERT INTO booking_event_cdc(event_id, booking_id, event_type, amount_cents, currency_code, event_time)
                   VALUES %s ON CONFLICT (event_id) DO NOTHING''',
                records,
            )
            cursor.execute(
                '''SELECT event_id, booking_id, event_type, amount_cents, currency_code, event_time
                   FROM booking_event_cdc ORDER BY source_lsn''',
            )
            rows = cursor.fetchall()
    return pd.DataFrame(rows, columns=['event_id', 'booking_id', 'event_type', 'amount_cents', 'currency_code', 'event_time'])

@test
def test_output(df):
    assert not df.empty
    assert {'event_id', 'booking_id', 'event_type', 'amount_cents', 'currency_code', 'event_time'} <= set(df.columns)
