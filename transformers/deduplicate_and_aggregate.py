import pandas as pd
from pandas import DataFrame
if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer

if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

@transformer
def deduplicate_and_aggregate(df: DataFrame, *args, **kwargs) -> DataFrame:
    clean = df.sort_values('event_time').drop_duplicates(subset=['event_id'], keep='last').copy()
    clean['event_time'] = pd.to_datetime(clean['event_time'], utc=True)
    clean = clean.sort_values(['event_time', 'event_id']).drop_duplicates(subset=['booking_id'], keep='last').copy()
    clean['event_date'] = clean['event_time'].dt.date.astype(str)
    clean['booking_status'] = clean['event_type'].map({
        'booking.paid.v1': 'paid',
        'booking.cancelled.v1': 'cancelled',
    })
    clean['currency_code'] = clean['currency_code'].str.upper()
    clean['source_events'] = clean['booking_id'].map(
        df.drop_duplicates(subset=['event_id']).groupby('booking_id')['event_id'].count()
    ).fillna(0).astype('int64')
    return clean[['booking_id', 'event_date', 'booking_status', 'amount_cents', 'currency_code', 'source_events']].reset_index(drop=True)

@test
def test_output(df: DataFrame, upstream=None) -> None:
    assert not df.empty
    assert df['booking_id'].is_unique
    assert df['booking_status'].isin(['paid', 'cancelled']).all()
    if upstream is not None:
        latest = upstream.sort_values('event_time').drop_duplicates(subset=['event_id'], keep='last')
        latest = latest.sort_values(['event_time', 'event_id']).drop_duplicates(subset=['booking_id'], keep='last')
        assert set(df['booking_id']) == set(latest['booking_id'])
        assert df.groupby('booking_id')['currency_code'].nunique().max() == 1
        assert int(df['amount_cents'].where(df.booking_status == 'paid', 0).sum()) == int(latest.loc[latest.event_type == 'booking.paid.v1', 'amount_cents'].sum())
        assert int(df['source_events'].sum()) >= len(latest)
