"""Strict one-day demand inference request and feature contracts."""
from __future__ import annotations

import math
import re
from datetime import date, timedelta

MODEL_NAME = 'DataForgeDailyDemand'
FEATURE_VERSION = 'daily-demand-lag-v1'
FEATURES = ['day_index', 'day_of_week', 'lag_1', 'lag_7', 'weekly_delta']
TARGET = 'ordered_units'
TARGET_DEFINITION = 'gross_ordered_units_per_product_utc_day'
HORIZON_DAYS = 1
CUTOFF_POLICY = 'features_use_complete_days_before_target_date'
MAX_INTEGER = 2**63 - 1


def parse_demand_prediction_request(
        payload: object) -> tuple[int, date, date, date, list[int]]:
    """Require a product, one target date and 14 explicitly dated integer labels."""
    required = {'product_key', 'date', 'history_start_date', 'history_end_date', 'history'}
    if not isinstance(payload, dict) or set(payload) != required:
        raise ValueError('invalid_demand_prediction_request')
    product_key = payload['product_key']
    if type(product_key) is not int or product_key <= 0:
        raise ValueError('invalid_demand_product_key')
    parsed_dates = []
    for key in ('date', 'history_start_date', 'history_end_date'):
        value = payload[key]
        if not isinstance(value, str):
            raise ValueError('invalid_demand_date')
        try:
            parsed = date.fromisoformat(value)
        except ValueError:
            raise ValueError('invalid_demand_date') from None
        if parsed.isoformat() != value:
            raise ValueError('invalid_demand_date')
        parsed_dates.append(parsed)
    target_date, history_start_date, history_end_date = parsed_dates
    try:
        expected_target = history_end_date + timedelta(days=HORIZON_DAYS)
    except OverflowError:
        raise ValueError('demand_horizon_mismatch') from None
    if target_date != expected_target:
        raise ValueError('demand_horizon_mismatch')
    history = payload['history']
    if (not isinstance(history, list) or len(history) != 14 or
            any(type(value) is not int or value < 0 or value > MAX_INTEGER
                for value in history)):
        raise ValueError('invalid_demand_history')
    if (history_end_date - history_start_date).days != len(history) - 1:
        raise ValueError('invalid_demand_history_dates')
    return product_key, target_date, history_start_date, history_end_date, history


def demand_serving_features(history: list[int], target_date: date,
                            first_observed_date: date) -> dict[str, int]:
    """Build the training-compatible one-step vector from the prior 14 days."""
    if (not isinstance(history, list) or len(history) != 14 or
            any(type(value) is not int or value < 0 or value > MAX_INTEGER
                for value in history) or
            not isinstance(target_date, date) or
            not isinstance(first_observed_date, date)):
        raise ValueError('invalid_demand_prediction_request')
    day_index = (target_date - first_observed_date).days
    if day_index < 14:
        raise ValueError('insufficient_demand_feature_history')
    lag_7 = history[-7]
    return {
        'day_index': day_index,
        'day_of_week': target_date.weekday(),
        'lag_1': history[-1],
        'lag_7': lag_7,
        'weekly_delta': lag_7 - history[0],
    }


def parse_gold_demand_rows(rows: list[tuple[date, int]],
                           last_observed_date: date) -> tuple[date, date, date, list[int]]:
    """Validate the 14 most recent Gold dates before one-day prediction."""
    if len(rows) != 14 or type(last_observed_date) is not date:
        raise ValueError('demand_gold_history_unavailable')
    ordered = list(reversed(rows))
    first = ordered[0][0]
    if type(first) is not date:
        raise ValueError('demand_gold_history_invalid')
    history = []
    for index, (day, units) in enumerate(ordered):
        try:
            expected_day = first + timedelta(days=index)
        except OverflowError:
            raise ValueError('demand_gold_history_invalid') from None
        if (type(day) is not date or day != expected_day or
                type(units) is not int or units < 0 or units > MAX_INTEGER):
            raise ValueError('demand_gold_history_invalid')
        history.append(units)
    end = ordered[-1][0]
    if end < last_observed_date:
        raise ValueError('demand_gold_history_stale')
    try:
        target = end + timedelta(days=HORIZON_DAYS)
    except OverflowError:
        raise ValueError('demand_gold_history_invalid') from None
    return target, first, end, history


def validate_demand_model_manifest(manifest: object) -> None:
    """Reject promoted manifests whose model, target or temporal contract drifted."""
    if not isinstance(manifest, dict):
        raise ValueError('demand_model_manifest_invalid')
    expected = {
        'model_name': MODEL_NAME,
        'feature_version': FEATURE_VERSION,
        'features': FEATURES,
        'target': TARGET,
        'target_definition': TARGET_DEFINITION,
        'horizon_days': HORIZON_DAYS,
        'cutoff_policy': CUTOFF_POLICY,
        'promotion_status': 'promoted',
    }
    if any(manifest.get(key) != value for key, value in expected.items()):
        raise ValueError('demand_model_manifest_invalid')
    version = manifest.get('model_version')
    if (isinstance(version, bool) or
            not re.fullmatch(r'[1-9][0-9]{0,18}', str(version))):
        raise ValueError('demand_model_manifest_invalid')
    run_id = manifest.get('run_id')
    tracking_uri = manifest.get('tracking_uri')
    model_uri = manifest.get('model_uri')
    product_key = manifest.get('product_key')
    if (not isinstance(run_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', run_id) or
            not isinstance(tracking_uri, str) or not tracking_uri.strip() or
            not isinstance(model_uri, str) or not model_uri.strip() or
            type(product_key) is not int or product_key <= 0):
        raise ValueError('demand_model_manifest_invalid')
    try:
        first = date.fromisoformat(manifest['first_observed_date'])
        last = date.fromisoformat(manifest['last_observed_date'])
        train_end = date.fromisoformat(manifest['metrics']['train_end'])
        holdout_start = date.fromisoformat(manifest['holdout_start'])
        holdout_end = date.fromisoformat(manifest['holdout_end'])
        metrics = manifest['metrics']
        baseline = metrics['baseline_wape']
        candidate = metrics['candidate_wape']
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError('demand_model_manifest_invalid') from None
    if any(parsed.isoformat() != value for parsed, value in (
            (first, manifest['first_observed_date']),
            (last, manifest['last_observed_date']),
            (train_end, metrics['train_end']),
            (holdout_start, manifest['holdout_start']),
            (holdout_end, manifest['holdout_end']))):
        raise ValueError('demand_model_manifest_invalid')
    if (first > train_end or train_end + timedelta(days=1) != holdout_start or
            holdout_end < holdout_start or holdout_end != last or
            type(baseline) not in (int, float) or type(candidate) not in (int, float) or
            not math.isfinite(baseline) or not math.isfinite(candidate) or
            baseline < 0 or candidate < 0 or candidate >= baseline):
        raise ValueError('demand_model_manifest_invalid')
