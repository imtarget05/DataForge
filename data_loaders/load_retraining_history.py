"""Load a daily USD Gold series for candidate retraining labels."""
from __future__ import annotations

import math
import os

import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test


@data_loader
def load_retraining_history(**kwargs) -> pd.DataFrame:
    del kwargs
    database_url = os.getenv('DATAFORGE_DATABASE_URL')
    if not database_url:
        raise RuntimeError('DATAFORGE_DATABASE_URL is required for observed retraining labels')
    currency_code = os.getenv('DATAFORGE_FORECAST_CURRENCY_CODE', 'USD').upper()
    if currency_code != 'USD':
        raise ValueError('forecast_retraining_currency_not_supported')
    import psycopg2

    with psycopg2.connect(database_url) as connection:
        connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
        with connection.cursor() as cursor:
            cursor.execute('''SELECT event_date,revenue_cents
                                FROM public.gold_daily_revenue
                               WHERE currency_code=%s
                               ORDER BY event_date''', (currency_code,))
            rows = cursor.fetchall()
    frame = pd.DataFrame(rows, columns=['event_date', 'revenue_cents'])
    frame['currency_code'] = currency_code
    if frame.empty:
        return frame
    frame['event_date'] = pd.to_datetime(frame['event_date'], errors='coerce')
    frame['revenue_cents'] = pd.to_numeric(frame['revenue_cents'], errors='raise')
    if frame['event_date'].isna().any():
        raise ValueError('forecast_label_dates_invalid')
    if not frame['revenue_cents'].map(math.isfinite).all():
        raise ValueError('forecast_label_revenue_invalid')
    if frame['event_date'].duplicated().any():
        raise ValueError('forecast_label_dates_not_unique')
    if (frame['revenue_cents'] < 0).any():
        raise ValueError('forecast_label_revenue_invalid')
    gaps = frame['event_date'].diff().dropna()
    if not gaps.eq(pd.Timedelta(days=1)).all():
        raise ValueError('forecast_label_dates_not_contiguous')
    return frame.reset_index(drop=True)


@test
def test_retraining_labels(output: pd.DataFrame) -> None:
    required = {'event_date', 'revenue_cents', 'currency_code'}
    assert required <= set(output.columns)
    if output.empty:
        return
    assert output.currency_code.eq('USD').all()
    assert output.event_date.notna().all()
    assert output.event_date.is_monotonic_increasing
    assert output.event_date.is_unique
    assert output.revenue_cents.map(math.isfinite).all()
    assert output.revenue_cents.ge(0).all()
    assert output.event_date.diff().dropna().eq(pd.Timedelta(days=1)).all()
