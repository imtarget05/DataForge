"""Train and register a leakage-aware fraud baseline on clearly synthetic labels."""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve, precision_score, recall_score

from booking_feature_dataset import FEATURE_VERSION, build_feature_dataset_rows

ROOT = Path(__file__).resolve().parent
DATA = ROOT / 'fixtures/fraud_events_synthetic.csv'
FEATURES = ['paid_event_count', 'paid_amount_cents', 'event_age_days']
MODEL_NAME = 'DataForgeFraudRisk'


def _chronological_train_test_split(frame: pd.DataFrame, train_fraction: float = 0.8):
    """Split in event-time order and require usable labels in both windows."""
    if not 0 < train_fraction < 1:
        raise ValueError('invalid_temporal_split_fraction')
    split = int(len(frame) * train_fraction)
    if split < 2 or len(frame) - split < 2:
        raise ValueError('synthetic_training_data_invalid')
    train, test = frame.iloc[:split], frame.iloc[split:]
    if train.event_time.max() >= test.event_time.min():
        raise ValueError('chronological_split_overlaps')
    if (set(train.is_fraud.unique()) != {0, 1} or
            set(test.is_fraud.unique()) != {0, 1}):
        raise ValueError('fraud_temporal_split_missing_class')
    return train, test


def _validate_synthetic_source(source: pd.DataFrame) -> pd.DataFrame:
    """Validate and normalize the synthetic CSV before creating feature events."""
    expected_columns = ['event_time', 'amount_cents', 'event_age_days', 'is_fraud']
    if list(source.columns) != expected_columns:
        raise ValueError('unexpected_synthetic_fraud_schema')
    try:
        parsed_times = [pd.Timestamp(value) for value in source.event_time]
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError('synthetic_training_data_invalid') from error
    if (len(source) < 200 or any(pd.isna(value) or value.tzinfo is None for value in parsed_times) or
            source.is_fraud.isna().any() or set(source.is_fraud.unique()) != {0, 1}):
        raise ValueError('synthetic_training_data_invalid')
    try:
        amounts = pd.to_numeric(source.amount_cents, errors='raise').to_numpy(dtype=float)
        ages = pd.to_numeric(source.event_age_days, errors='raise').to_numpy(dtype=float)
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError('synthetic_training_data_invalid') from error
    if (not np.isfinite(amounts).all() or not np.isfinite(ages).all() or
            (amounts < 0).any() or (amounts > 10**12).any() or (ages < 0).any() or
            not np.equal(amounts, np.floor(amounts)).all() or
            not np.equal(ages, np.floor(ages)).all()):
        raise ValueError('synthetic_training_data_invalid')
    normalized = source.copy()
    normalized['event_time'] = pd.to_datetime(parsed_times, utc=True)
    if normalized.event_time.duplicated().any():
        raise ValueError('synthetic_training_data_invalid')
    minimum_time = datetime.min.replace(tzinfo=timezone.utc)
    maximum_time = datetime.max.replace(tzinfo=timezone.utc)
    for event_time, age in zip(normalized.event_time, ages):
        event_time = event_time.to_pydatetime()
        try:
            oldest_feature_time = event_time - timedelta(days=int(age) + 3)
            decision_time = event_time + timedelta(days=max(0, 5 - int(age)))
        except (OverflowError, ValueError) as error:
            raise ValueError('synthetic_training_data_invalid') from error
        if oldest_feature_time < minimum_time or decision_time > maximum_time:
            raise ValueError('synthetic_training_data_invalid')
    normalized['amount_cents'] = amounts.astype(np.int64)
    normalized['event_age_days'] = ages.astype(np.int64)
    if normalized.is_fraud.mean() > 0.2:
        raise ValueError('synthetic_labels_must_be_imbalanced')
    return normalized


def _validate_synthetic_feature_snapshots(snapshots: list[dict], expected_booking_ids: set[str]) -> None:
    """Require one complete, single-currency point-in-time row per labeled booking."""
    observed_ids = []
    for snapshot in snapshots:
        if not isinstance(snapshot, dict):
            raise ValueError('synthetic_feature_snapshot_invalid')
        booking_id = snapshot.get('booking_id')
        if not isinstance(booking_id, str) or booking_id not in expected_booking_ids:
            raise ValueError('synthetic_feature_snapshot_invalid')
        observed_ids.append(booking_id)
        amount = snapshot.get('paid_amount_cents')
        age = snapshot.get('event_age_days')
        count = snapshot.get('paid_event_count')
        if (snapshot.get('multiple_currencies') is not False or
                snapshot.get('currency_code') != 'USD' or
                type(amount) is not int or amount < 0 or
                type(age) is not int or age < 0 or
                type(count) is not int or count < 0):
            raise ValueError('synthetic_feature_snapshot_currency_invalid')
    if (len(observed_ids) != len(expected_booking_ids) or
            len(set(observed_ids)) != len(observed_ids) or
            set(observed_ids) != expected_booking_ids):
        raise ValueError('synthetic_feature_snapshot_parity_failed')


def main(input_path: Path = DATA, artifacts_dir: Path | None = None) -> dict:
    raw = input_path.read_bytes()
    source = pd.read_csv(input_path, parse_dates=['event_time'])
    source = _validate_synthetic_source(source).sort_values('event_time').reset_index(drop=True)
    artifacts_dir = artifacts_dir or ROOT / 'artifacts'
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    event_rows, cutoffs = [], {}
    for index, row in source.iterrows():
        booking_id = f'synthetic-fraud-{index:05d}'
        decision_time = row.event_time.to_pydatetime().astimezone(timezone.utc)
        age_days = int(row.event_age_days)
        decision_time = decision_time + timedelta(days=max(0, 5 - age_days))
        age_days = max(age_days, 5)
        earlier_paid_amount = int(row.amount_cents * 0.4)
        history = [
            ('paid', earlier_paid_amount, age_days + 3),
            ('paid', int(row.amount_cents) - earlier_paid_amount, age_days),
            ('cancelled', 0, age_days - 2),
        ]
        for event_index, (event_type, amount, event_age_days) in enumerate(history):
            event_rows.append({'booking_id': booking_id, 'event_id': f'{booking_id}-{event_index}',
                               'event_type': event_type, 'amount_cents': amount,
                               'currency_code': 'USD',
                               'event_time': decision_time - timedelta(days=max(event_age_days, 0)),
                               'is_deleted': False})
        cutoffs[booking_id] = decision_time
    snapshots = build_feature_dataset_rows(event_rows, cutoffs)
    expected_booking_ids = set(cutoffs)
    _validate_synthetic_feature_snapshots(snapshots, expected_booking_ids)
    snapshot_frame = pd.DataFrame(snapshots).set_index('booking_id')
    frame = pd.DataFrame({'booking_id': [f'synthetic-fraud-{index:05d}' for index in source.index],
                          'event_time': source.event_time, 'is_fraud': source.is_fraud})
    frame = frame.join(snapshot_frame[FEATURES], on='booking_id').sort_values('event_time').reset_index(drop=True)
    expected_by_booking = {
        f'synthetic-fraud-{index:05d}': {
            'age': max(int(row.event_age_days), 5) - 2,
            'amount': int(row.amount_cents),
        }
        for index, row in source.iterrows()
    }
    expected_age = frame.booking_id.map(lambda booking_id: expected_by_booking[booking_id]['age']).to_numpy()
    expected_amount = frame.booking_id.map(lambda booking_id: expected_by_booking[booking_id]['amount']).to_numpy()
    if (frame[FEATURES].isna().any().any() or
            not np.allclose(frame.event_age_days.to_numpy(), expected_age) or
            not (frame.paid_event_count == 2).all() or
            not np.array_equal(frame.paid_amount_cents.to_numpy(), expected_amount)):
        raise ValueError('synthetic_feature_snapshot_parity_failed')
    train, test = _chronological_train_test_split(frame)
    x_train, x_test = train[FEATURES], test[FEATURES]
    y_train, y_test = train.is_fraud.to_numpy(), test.is_fraud.to_numpy()
    baseline = LogisticRegression(max_iter=1000, random_state=17).fit(x_train, y_train)
    candidate = LogisticRegression(max_iter=1000, class_weight='balanced', random_state=17).fit(x_train, y_train)
    train_scores = candidate.predict_proba(x_train)[:, 1]
    precision_train, recall_train, thresholds = precision_recall_curve(y_train, train_scores)
    f1 = 2 * precision_train[:-1] * recall_train[:-1] / np.maximum(precision_train[:-1] + recall_train[:-1], 1e-12)
    threshold = float(thresholds[int(np.argmax(f1))])

    def metrics(model, decision_threshold: float) -> dict:
        scores = model.predict_proba(x_test)[:, 1]
        predicted = scores >= decision_threshold
        return {'pr_auc': round(float(average_precision_score(y_test, scores)), 6),
                'threshold': round(decision_threshold, 6),
                'precision': round(float(precision_score(y_test, predicted, zero_division=0)), 6),
                'recall': round(float(recall_score(y_test, predicted, zero_division=0)), 6),
                'positive_predictions': int(predicted.sum())}

    comparison = {'baseline_logistic': metrics(baseline, 0.5), 'candidate_balanced_logistic': metrics(candidate, threshold),
                  'train_rows': len(train), 'holdout_rows': len(test), 'positive_rate': round(float(frame.is_fraud.mean()), 6),
                  'train_end': train.event_time.max().isoformat(), 'holdout_start': test.event_time.min().isoformat(),
                  'dataset_sha256': hashlib.sha256(raw).hexdigest(), 'label_source': 'synthetic',
                  'feature_version': FEATURE_VERSION}
    comparison['holdout_metrics'] = {'baseline_logistic': comparison['baseline_logistic'],
                                     'candidate_balanced_logistic': comparison['candidate_balanced_logistic']}
    tracking_uri = f"sqlite:///{(artifacts_dir / 'fraud-mlflow.db').resolve()}"
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment('dataforge-fraud-risk-synthetic')
    with mlflow.start_run(run_name='balanced-logistic-temporal-holdout') as run:
        mlflow.log_params({'candidate': 'LogisticRegression(class_weight=balanced)', 'baseline': 'LogisticRegression',
                           'split': 'chronological_80_20', 'features': ','.join(FEATURES),
                           'decision_threshold_source': 'training_only_f1',
                           'feature_history': 'synthetic_multi_event_booking_history'})
        mlflow.log_metrics({'baseline_pr_auc': comparison['baseline_logistic']['pr_auc'],
                            'candidate_pr_auc': comparison['candidate_balanced_logistic']['pr_auc'],
                            'candidate_precision': comparison['candidate_balanced_logistic']['precision'],
                            'candidate_recall': comparison['candidate_balanced_logistic']['recall'],
                            'candidate_threshold': threshold})
        model_info = mlflow.sklearn.log_model(candidate, 'model', signature=infer_signature(x_train, y_train),
                                               input_example=x_train.head(3), serialization_format='cloudpickle')
        mlflow.log_dict(comparison, 'reports/fraud-comparison.json')
        registered = mlflow.register_model(model_info.model_uri, MODEL_NAME)
    manifest = {**comparison, 'run_id': run.info.run_id, 'model_name': MODEL_NAME,
                'model_version': registered.version, 'model_uri': model_info.model_uri,
                'tracking_uri': tracking_uri, 'features': FEATURES, 'decision_threshold': threshold}
    output = artifacts_dir / 'fraud_model.json'
    output.write_text(json.dumps(manifest, indent=2) + '\n')
    print(json.dumps(manifest, indent=2))
    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', type=Path, default=DATA)
    parser.add_argument('--artifacts-dir', type=Path)
    args = parser.parse_args()
    main(args.input, args.artifacts_dir)
