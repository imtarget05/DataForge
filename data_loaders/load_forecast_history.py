import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test

@data_loader
def load_forecast_history(**kwargs):
    return pd.read_csv('fixtures/forecast_daily_revenue.csv', parse_dates=['event_date'])

@test
def test_history(df):
    assert len(df) == 210
    assert df.event_date.is_monotonic_increasing
    assert df.event_date.is_unique
    assert (df.revenue_cents >= 0).all()
