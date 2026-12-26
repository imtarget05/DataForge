"""Train an isolated, one-day-ahead demand candidate from a single product mart.

The target is gross ordered units, including lines later cancelled. Each
holdout prediction uses only observed prior days; this is a rolling one-step
evaluation, not a multi-day forecast from one origin.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from contextlib import closing
from datetime import date, datetime, timedelta
from numbers import Integral
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error

from train_forecast import wape


MODEL_NAME = 'DataForgeDailyDemand'
FEATURE_VERSION = 'daily-demand-lag-v1'
FEATURES = ['day_index', 'day_of_week', 'lag_1', 'lag_7', 'weekly_delta']
TARGET = 'ordered_units'
TARGET_DEFINITION = 'gross_ordered_units_per_product_utc_day'
HORIZON_DAYS = 1
CUTOFF_POLICY = 'features_use_complete_days_before_target_date'
MIN_DAYS = 60
MAX_INTEGER = 2**63 - 1


def prepare_demand_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Require one contiguous daily product series with exact integer labels."""
    required = {'date_key', 'product_key', 'ordered_units'}
    if not isinstance(frame, pd.DataFrame) or not required <= set(frame.columns):
        raise ValueError('invalid_demand_frame')
    if len(frame) < MIN_DAYS:
        raise ValueError('insufficient_demand_history')
    if frame.isna().any().any():
        raise ValueError('invalid_demand_value')
    products = frame.product_key.tolist()
    if any(isinstance(value, (bool, np.bool_)) or not isinstance(value, Integral)
           or value <= 0 for value in products) or len(set(products)) != 1:
        raise ValueError('demand_requires_one_product')
    labels = frame.ordered_units.tolist()
    if any(isinstance(value, (bool, np.bool_)) or not isinstance(value, Integral)
           or value < 0 or value > MAX_INTEGER for value in labels):
        raise ValueError('invalid_demand_units')
    parsed_dates = []
    for value in frame.date_key:
        if isinstance(value, date) and not isinstance(value, datetime):
            parsed_dates.append(value)
        elif isinstance(value, str):
            try:
                parsed = date.fromisoformat(value)
            except ValueError:
                raise ValueError('invalid_demand_date') from None
            if parsed.isoformat() != value:
                raise ValueError('invalid_demand_date')
            parsed_dates.append(parsed)
        else:
            raise ValueError('invalid_demand_date')
    if len(set(parsed_dates)) != len(parsed_dates):
        raise ValueError('duplicate_demand_date')
    result = pd.DataFrame({
        'date_key': parsed_dates,
        'product_key': [int(products[0])] * len(products),
        'ordered_units': [int(value) for value in labels],
    }).sort_values('date_key').reset_index(drop=True)
    if any(b - a != timedelta(days=1) for a, b in
           zip(result.date_key, result.date_key.iloc[1:])):
        raise ValueError('demand_history_has_gaps')
    return result


def demand_feature_rows(frame: pd.DataFrame) -> pd.DataFrame:
    """Construct past-only features for rolling one-step prediction."""
    result = frame.copy()
    result['day_index'] = np.arange(len(result))
    result['day_of_week'] = [day.weekday() for day in result.date_key]
    result['lag_1'] = result.ordered_units.shift(1)
    result['lag_7'] = result.ordered_units.shift(7)
    result['lag_14'] = result.ordered_units.shift(14)
    result['weekly_delta'] = result.lag_7 - result.lag_14
    return result.dropna().reset_index(drop=True)


def evaluate_demand(frame: pd.DataFrame) -> tuple[dict, LinearRegression, pd.DataFrame]:
    """Fit on earlier dates and score the later rolling one-step holdout."""
    normalized = prepare_demand_frame(frame)
    featured = demand_feature_rows(normalized)
    split = int(len(featured) * 0.8)
    training, holdout = featured.iloc[:split], featured.iloc[split:]
    if training.date_key.max() >= holdout.date_key.min() or len(holdout) < 7:
        raise ValueError('invalid_demand_temporal_split')
    model = LinearRegression().fit(training[FEATURES].astype(float), training.ordered_units)
    actual = holdout.ordered_units.to_numpy(dtype=float)
    baseline = holdout.lag_7.to_numpy(dtype=float)
    predicted = np.maximum(0, model.predict(holdout[FEATURES].astype(float)))
    metrics = {
        'baseline_wape': wape(actual, baseline),
        'candidate_wape': wape(actual, predicted),
        'mae_units': float(mean_absolute_error(actual, predicted)),
        'rmse_units': float(mean_squared_error(actual, predicted) ** 0.5),
        'train_rows': int(len(training)),
        'test_rows': int(len(holdout)),
        'train_end': training.date_key.max().isoformat(),
        'test_start': holdout.date_key.min().isoformat(),
        'test_end': holdout.date_key.max().isoformat(),
    }
    return metrics, model, holdout


def load_demand_mart(database_url: str, product_key: int) -> pd.DataFrame:
    """Read only one product from the published current demand view."""
    if not database_url or type(product_key) is not int or product_key <= 0:
        raise ValueError('invalid_demand_source')
    import psycopg2

    with closing(psycopg2.connect(database_url)) as connection, connection, connection.cursor() as cursor:
        cursor.execute('SET TRANSACTION READ ONLY')
        cursor.execute('SELECT set_config(%s, %s, true)', ('statement_timeout', '5000'))
        cursor.execute(
            '''SELECT date_key, product_key, ordered_units
               FROM dataforge_portfolio.current_mart_demand_daily
               WHERE product_key = %s ORDER BY date_key''', (product_key,))
        return pd.DataFrame(cursor.fetchall(), columns=['date_key', 'product_key', 'ordered_units'])


def synthetic_demand_fixture(days: int = 120, product_key: int = 1) -> pd.DataFrame:
    """Deterministic local-only fixture with a weekly shape and upward trend."""
    start = date(2026, 1, 1)
    return pd.DataFrame({
        'date_key': [start + timedelta(days=index) for index in range(days)],
        'product_key': [product_key] * days,
        'ordered_units': [30 + index // 3 + (index % 7) * 4 for index in range(days)],
    })


def train_candidate(frame: pd.DataFrame, artifacts_dir: Path,
                    *, source: str) -> dict:
    """Register a pending candidate only if it beats seasonal naive."""
    normalized = prepare_demand_frame(frame)
    metrics, model, holdout = evaluate_demand(normalized)
    if metrics['candidate_wape'] >= metrics['baseline_wape']:
        raise RuntimeError('demand_candidate_did_not_beat_baseline')
    digest = hashlib.sha256(normalized.to_csv(index=False).encode()).hexdigest()
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature

    tracking_uri = os.environ.get('MLFLOW_TRACKING_URI', f'sqlite:///{artifacts_dir / "mlflow.db"}')
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment('dataforge-daily-demand')
    features = demand_feature_rows(normalized)
    training = features[features.date_key < holdout.date_key.min()]
    with mlflow.start_run(run_name='linear-regression-rolling-one-day') as run:
        mlflow.log_params({
            'model': 'LinearRegression', 'product_key': int(normalized.product_key.iloc[0]),
            'dataset_sha256': digest, 'source': source,
            'feature_version': FEATURE_VERSION, 'evaluation': 'rolling_one_day',
            'target': TARGET, 'target_definition': TARGET_DEFINITION,
            'horizon_days': HORIZON_DAYS, 'cutoff_policy': CUTOFF_POLICY,
        })
        mlflow.log_metrics({key: value for key, value in metrics.items()
                            if isinstance(value, (int, float))})
        info = mlflow.sklearn.log_model(
            model, artifact_path='model',
            signature=infer_signature(training[FEATURES].astype(float),
                                      model.predict(training[FEATURES].astype(float))),
            input_example=training[FEATURES].astype(float).head(3),
            serialization_format='cloudpickle',
        )
        registered = mlflow.register_model(info.model_uri, MODEL_NAME)
        manifest = {
            'model_name': MODEL_NAME, 'model_version': registered.version,
            'model_uri': info.model_uri, 'run_id': run.info.run_id,
            'tracking_uri': tracking_uri, 'dataset_sha256': digest,
            'artifacts_dir': str(artifacts_dir.resolve()),
            'source': source, 'product_key': int(normalized.product_key.iloc[0]),
            'feature_version': FEATURE_VERSION, 'features': FEATURES,
            'target': TARGET, 'target_definition': TARGET_DEFINITION,
            'horizon_days': HORIZON_DAYS, 'cutoff_policy': CUTOFF_POLICY,
            'evaluation': 'rolling_one_day', 'metrics': metrics,
            'holdout_start': metrics['test_start'],
            'holdout_end': metrics['test_end'],
            'last_observed_date': normalized.date_key.max().isoformat(),
            'promotion_status': 'pending_approval',
        }
        path = artifacts_dir / 'candidates' / f'{run.info.run_id}.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        manifest['candidate_path'] = str(path.resolve())
        path.write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser()
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--synthetic-fixture', action='store_true')
    source.add_argument('--input', type=Path)
    source.add_argument('--database-url')
    parser.add_argument('--product-key', type=int)
    parser.add_argument('--artifacts-dir', type=Path, required=True)
    args = parser.parse_args()
    if args.synthetic_fixture:
        frame, label = synthetic_demand_fixture(
            product_key=args.product_key if args.product_key is not None else 1), 'synthetic_fixture'
    elif args.input:
        frame, label = pd.read_csv(args.input), 'csv_input'
        if args.product_key is not None and set(frame.get('product_key', [])) != {args.product_key}:
            parser.error('--product-key does not match the CSV product')
    else:
        if args.product_key is None:
            parser.error('--product-key is required with --database-url')
        frame, label = load_demand_mart(args.database_url, args.product_key), 'portfolio_mart'
    print(json.dumps(train_candidate(frame, args.artifacts_dir, source=label), indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
