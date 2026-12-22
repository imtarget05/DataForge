"""Validate the loader's one-current-state-per-booking CDC contract."""
from datetime import date, datetime
from numbers import Integral

import numpy as np
from pandas import DataFrame

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer

if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

MAX_AMOUNT_CENTS = 2**63 - 1
MAX_SOURCE_EVENTS = 2**31 - 1


@transformer
def deduplicate_cdc_booking_state(df: DataFrame, *args, **kwargs) -> DataFrame:
    columns = ['booking_id','event_date','booking_status','amount_cents','currency_code','source_events','is_deleted']
    missing = set(columns) - set(df.columns)
    if missing:
        raise ValueError('missing_cdc_booking_state_columns')
    current = df[columns].copy()
    if current.empty:
        current['event_date'] = current['event_date'].astype(str)
        current['amount_cents'] = current['amount_cents'].astype('int64')
        current['source_events'] = current['source_events'].astype('int64')
        current['is_deleted'] = current['is_deleted'].astype(bool)
        return current.reset_index(drop=True)
    if not current['booking_id'].map(
            lambda value: isinstance(value, str) and bool(value.strip())).all():
        raise ValueError('invalid_cdc_booking_id')
    if current['booking_id'].duplicated().any():
        raise ValueError('duplicate_cdc_booking_state')
    normalized_dates = []
    for value in current['event_date']:
        if isinstance(value, date) and not isinstance(value, datetime):
            parsed_date = value
        elif isinstance(value, str):
            try:
                parsed_date = date.fromisoformat(value)
            except ValueError as error:
                raise ValueError('invalid_cdc_event_date') from error
            if parsed_date.isoformat() != value:
                raise ValueError('invalid_cdc_event_date')
        else:
            raise ValueError('invalid_cdc_event_date')
        normalized_dates.append(parsed_date.isoformat())
    if not current['booking_status'].isin(['paid','cancelled']).all():
        raise ValueError('invalid_cdc_booking_status')
    if not current['is_deleted'].map(lambda value: isinstance(value, (bool, np.bool_))).all():
        raise ValueError('invalid_cdc_delete_flag')
    bounds = {
        'amount_cents': (0, MAX_AMOUNT_CENTS),
        'source_events': (1, MAX_SOURCE_EVENTS),
    }
    for column, (minimum, maximum) in bounds.items():
        if not current[column].map(
                lambda value: not isinstance(value, (bool, np.bool_)) and
                isinstance(value, Integral) and minimum <= value <= maximum).all():
            raise ValueError(f'invalid_cdc_{column}')
    current['event_date'] = normalized_dates
    current['amount_cents'] = current['amount_cents'].astype('int64')
    current['source_events'] = current['source_events'].astype('int64')
    active = current[~current['is_deleted']]
    if not active['currency_code'].isin(['USD','EUR']).all():
        raise ValueError('invalid_cdc_currency_code')
    return current.sort_values(['event_date','booking_id']).reset_index(drop=True)


@test
def test_output(df: DataFrame) -> None:
    assert df['booking_id'].is_unique
    assert df['booking_status'].isin(['paid','cancelled']).all()
    assert df.loc[~df['is_deleted'], 'currency_code'].isin(['USD','EUR']).all()
