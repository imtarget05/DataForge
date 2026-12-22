"""Check real forecast drift and register a candidate without promoting it."""
from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta, timezone
from numbers import Integral
from typing import Callable, TypeVar
from urllib.request import Request, urlopen

T = TypeVar('T')


def _has_contiguous_labels_after(frame, training_end, minimum: int = 30,
                                 as_of=None) -> bool:
    import pandas as pd

    required = {'event_date', 'revenue_cents', 'currency_code'}
    if (not hasattr(frame, 'columns') or not required.issubset(frame.columns) or
            type(minimum) is not int or minimum < 1):
        return False
    dates = pd.to_datetime(frame['event_date'], errors='coerce')
    amounts = frame['revenue_cents']
    if dates.isna().any() or any(value != value.normalize() for value in dates):
        return False
    currencies = frame['currency_code']
    if not currencies.map(lambda value: isinstance(value, str) and value == 'USD').all():
        return False
    all_dates = [value.date() for value in dates]
    try:
        if isinstance(training_end, datetime):
            if training_end.tzinfo is not None and training_end.utcoffset() is not None:
                training_end = training_end.astimezone(timezone.utc).date()
            else:
                training_end = training_end.date()
        elif not isinstance(training_end, date):
            training_end = pd.Timestamp(training_end).date()
        if as_of is None:
            cutoff = datetime.now(timezone.utc).date()
        elif isinstance(as_of, datetime):
            if as_of.tzinfo is None or as_of.utcoffset() is None:
                return False
            cutoff = as_of.astimezone(timezone.utc).date()
        elif isinstance(as_of, date):
            cutoff = as_of
        else:
            parsed_cutoff = pd.Timestamp(as_of)
            if parsed_cutoff.tzinfo is None and not (
                    isinstance(as_of, str) and len(as_of) == 10 and as_of[4:5] == '-'
                    and as_of[7:8] == '-'):
                return False
            cutoff = (parsed_cutoff.tz_convert('UTC').date() if parsed_cutoff.tzinfo is not None
                      else parsed_cutoff.date())
    except (TypeError, ValueError, OverflowError):
        return False
    if not all(amounts.map(lambda value: not isinstance(value, bool) and
                           isinstance(value, Integral) and 0 <= value <= 2**63 - 1)):
        return False
    if any(value > cutoff for value in all_dates):
        return False
    if len(all_dates) != len(set(all_dates)):
        return False
    observed = sorted(value for value in all_dates if value > training_end)
    if len(observed) < minimum or not observed:
        return False
    if observed[0] != training_end + pd.Timedelta(days=1):
        return False
    return all((right - left).days == 1 for left, right in zip(observed, observed[1:]))


def _valid_drift_response(drift: object) -> bool:
    """Validate the public drift-status and metric relationship before retraining."""
    if not isinstance(drift, dict):
        return False
    if type(drift.get('labels_available')) is not bool:
        return False
    status = drift.get('status')
    if status == 'unknown':
        return True
    if status not in {'stable', 'drift'}:
        return False
    psi, threshold = drift.get('psi'), drift.get('threshold')
    if type(psi) not in (int, float) or type(threshold) not in (int, float):
        return False
    try:
        psi_value, threshold_value = float(psi), float(threshold)
    except (OverflowError, ValueError):
        return False
    if (not math.isfinite(psi_value) or not math.isfinite(threshold_value) or
            psi_value < 0 or threshold_value <= 0):
        return False
    return (psi_value >= threshold_value) == (status == 'drift')


def _valid_pending_candidate(candidate: object, candidate_path, artifacts_dir,
                             tracking_uri: str) -> bool:
    """Validate candidate identity, artifact scope, and metric gate before reporting it."""
    from pathlib import Path

    resolved_artifacts = Path(artifacts_dir).resolve()
    resolved_candidate = Path(candidate_path).resolve()
    if resolved_candidate.parent != resolved_artifacts / 'candidates':
        return False
    if not isinstance(candidate, dict) or candidate.get('promotion_status') != 'pending_approval':
        return False
    if (candidate.get('model_name') != 'DataForgeDailyRevenue' or
            not isinstance(candidate.get('run_id'), str) or not candidate['run_id'].strip() or
            candidate.get('artifacts_dir') != str(resolved_artifacts) or
            candidate.get('candidate_path') != str(resolved_candidate) or
            candidate.get('tracking_uri') != tracking_uri or
            candidate.get('feature_version') != 'daily-revenue-lag-v1' or
            candidate.get('features') != ['day_index', 'day_of_week', 'lag_7', 'weekly_delta']):
        return False
    version = candidate.get('model_version')
    if isinstance(version, bool) or not isinstance(version, (str, int)):
        return False
    if not str(version).isdecimal() or int(version) < 1:
        return False
    try:
        train_end = date.fromisoformat(candidate['train_end'])
        test_start = date.fromisoformat(candidate['test_start'])
        last_observed = date.fromisoformat(candidate['last_observed_date'])
        if (train_end.isoformat() != candidate['train_end'] or
                test_start.isoformat() != candidate['test_start'] or
                last_observed.isoformat() != candidate['last_observed_date'] or
                test_start != train_end + timedelta(days=1) or
                last_observed < test_start):
            return False
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    metrics = candidate.get('metrics')
    if not isinstance(metrics, dict):
        return False
    baseline, score = metrics.get('baseline_wape'), metrics.get('candidate_wape')
    if type(baseline) not in (int, float) or type(score) not in (int, float):
        return False
    try:
        baseline_value, score_value = float(baseline), float(score)
    except (OverflowError, ValueError):
        return False
    if (not math.isfinite(baseline_value) or not math.isfinite(score_value) or
            baseline_value < 0 or score_value < 0 or score_value >= baseline_value):
        return False
    return True


def _candidate_dates_match_frame(candidate: dict, frame) -> bool:
    """Bind candidate cutoff metadata to the exact chronological labels given to training."""
    import pandas as pd

    if not hasattr(frame, 'columns') or 'event_date' not in frame.columns:
        return False
    dates = pd.to_datetime(frame['event_date'], errors='coerce')
    if dates.isna().any() or any(value != value.normalize() for value in dates):
        return False
    dates = dates.sort_values().reset_index(drop=True)
    feature_rows = len(dates) - 14
    split = int(feature_rows * 0.8)
    train_index = 14 + split - 1
    test_index = 14 + split
    if split < 1 or test_index >= len(dates):
        return False
    expected = {
        'train_end': dates.iloc[train_index].date().isoformat(),
        'test_start': dates.iloc[test_index].date().isoformat(),
        'last_observed_date': dates.iloc[-1].date().isoformat(),
    }
    return all(candidate.get(key) == value for key, value in expected.items())


def send_retraining_failure_alert(error: Exception, webhook_url: str, token: str = '') -> None:
    if not webhook_url:
        return
    payload = {'event': 'forecast_retraining_failed', 'pipeline': 'forecast_retraining',
               'error_type': type(error).__name__, 'occurred_at': datetime.now(timezone.utc).isoformat()}
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['Authorization'] = f'Bearer {token}'
    request = Request(webhook_url, data=json.dumps(payload).encode(), headers=headers, method='POST')
    with urlopen(request, timeout=5) as response:
        if not 200 <= response.status < 300:
            raise RuntimeError(f'Retraining alert endpoint returned HTTP {response.status}')


def run_with_failure_alert(operation: Callable[[], T], webhook_url: str, token: str = '', logger=None) -> T:
    try:
        return operation()
    except Exception as error:
        if webhook_url:
            try:
                send_retraining_failure_alert(error, webhook_url, token)
            except Exception as alert_error:
                if logger:
                    logger.warning('Forecast retraining failure alert delivery failed (%s)', type(alert_error).__name__)
        raise

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter, test


def _run_candidate_retraining(frame, environ=None):
    import hashlib
    import json
    import os
    import subprocess
    import sys
    import tempfile
    from pathlib import Path
    from urllib.request import Request, urlopen

    root = Path.cwd()
    worker_env = dict(os.environ if environ is None else environ)
    token = worker_env.get('DATAFORGE_ANALYTICS_TOKEN', '')
    if not token:
        raise RuntimeError('DATAFORGE_ANALYTICS_TOKEN is required for scheduled retraining')
    base = worker_env.get('DATAFORGE_ANALYTICS_URL', 'http://127.0.0.1:6790').rstrip('/')
    request = Request(f'{base}/v1/models/drift', headers={'Authorization': f'Bearer {token}'})
    with urlopen(request, timeout=10) as response:
        try:
            drift = json.loads(response.read())
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise RuntimeError('Drift endpoint returned an invalid response') from None
    if not _valid_drift_response(drift):
        raise RuntimeError('Drift endpoint returned an invalid response')
    if not hasattr(frame, 'event_date') or not hasattr(frame, 'revenue_cents'):
        raise ValueError('Forecast labels require event_date and revenue_cents columns')
    artifacts_dir = Path(worker_env.get('DATAFORGE_ARTIFACTS_DIR', str(root / 'artifacts')))
    manifest = artifacts_dir / 'forecast_model.json'
    drift_status = drift.get('status', 'unknown')
    if drift_status != 'drift':
        return {'status': 'skipped_no_drift', 'drift_status': drift_status,
                'labeled_rows': int(len(frame)), 'drift': {key: drift.get(key) for key in
                ('status', 'psi', 'threshold', 'prediction_windows', 'labels_available')}}
    if drift.get('labels_available') is not True:
        return {'status': 'skipped_insufficient_labels', 'reason': 'labels_unavailable',
                'drift_status': drift_status, 'labeled_rows': int(len(frame)),
                'required_labels': 30, 'drift': {key: drift.get(key) for key in
                ('status', 'psi', 'threshold', 'prediction_windows', 'labels_available')}}
    if len(frame) < 30:
        return {'status': 'skipped_insufficient_labels', 'drift_status': drift_status,
                'labeled_rows': int(len(frame)), 'required_labels': 30}
    trainer = worker_env.get('DATAFORGE_ML_PYTHON', sys.executable)
    # The trainer receives a materialized CSV and a tracking URI. Build a
    # minimal environment instead of forwarding unrelated Mage credentials
    # (cloud, source-control, database, scheduler, or alert secrets).
    trainer_env = {name: worker_env[name] for name in (
        'PATH', 'HOME', 'USER', 'LOGNAME', 'TMPDIR', 'TMP', 'TEMP',
        'LANG', 'LC_ALL', 'SYSTEMROOT', 'WINDIR', 'MLFLOW_TRACKING_URI',
    ) if worker_env.get(name)}
    if not manifest.is_file():
        return {'status': 'skipped_insufficient_labels', 'reason': 'model_manifest_unavailable',
                'drift_status': drift_status, 'labeled_rows': int(len(frame)),
                'required_labels': 30}
    try:
        current_manifest = json.loads(manifest.read_text())
        training_end = datetime.fromisoformat(current_manifest['train_end']).date()
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        raise RuntimeError('Forecast model manifest has an invalid training cutoff') from None
    if not _has_contiguous_labels_after(frame, training_end):
        return {'status': 'skipped_insufficient_labels', 'reason': 'label_window_mismatch',
                'drift_status': drift_status, 'labeled_rows': int(len(frame)),
                'required_labels': 30}
    if not trainer_env.get('MLFLOW_TRACKING_URI'):
        tracking_uri = current_manifest.get('tracking_uri')
        if not isinstance(tracking_uri, str) or not tracking_uri:
            raise RuntimeError('Forecast model manifest has an invalid tracking URI')
        trainer_env['MLFLOW_TRACKING_URI'] = tracking_uri
    candidate_dir = artifacts_dir / 'candidates'
    before = {path.resolve() for path in candidate_dir.glob('*.json')} if candidate_dir.is_dir() else set()
    columns = ['event_date', 'revenue_cents']
    if 'currency_code' in frame.columns:
        columns.append('currency_code')
    temporary_input = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as handle:
            temporary_input = Path(handle.name)
        frame[columns].to_csv(temporary_input, index=False, date_format='%Y-%m-%d')
        completed = subprocess.run(
            [trainer, str(root / 'train_forecast.py'), '--input', str(temporary_input),
             '--candidate-only', '--artifacts-dir', str(artifacts_dir)],
            cwd=root, env=trainer_env, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, timeout=300,
        )
        if completed.returncode:
            raise RuntimeError(f'Candidate trainer failed with exit code {completed.returncode}')
        candidates = [path for path in candidate_dir.glob('*.json') if path.resolve() not in before]
        if len(candidates) != 1:
            raise RuntimeError('Candidate trainer did not create exactly one new candidate manifest')
        candidate_path = candidates[0].resolve()
        if candidate_path.parent != candidate_dir.resolve():
            raise RuntimeError('Candidate trainer produced a candidate outside the run directory')
        try:
            candidate = json.loads(candidate_path.read_text())
        except (OSError, json.JSONDecodeError):
            raise RuntimeError('Candidate trainer produced an invalid candidate manifest') from None
        tracking_uri = trainer_env.get('MLFLOW_TRACKING_URI', '')
        if isinstance(candidate, dict) and candidate.get('promotion_status') != 'pending_approval':
            raise RuntimeError('Candidate trainer did not leave the model pending approval')
        if not _valid_pending_candidate(candidate, candidate_path, artifacts_dir, tracking_uri):
            raise RuntimeError('Candidate trainer produced a candidate with invalid identity or metric gate')
        if not _candidate_dates_match_frame(candidate, frame):
            raise RuntimeError('Candidate trainer produced cutoff metadata that does not match label data')
    finally:
        if temporary_input is not None:
            temporary_input.unlink(missing_ok=True)
    result = {'status': 'pending_approval', 'drift_status': drift_status,
              'labeled_rows': int(len(frame)), 'candidate': candidate}
    result['acceptance_report_ref'] = (
        f'sha256:{hashlib.sha256(candidate_path.read_bytes()).hexdigest()}')
    result['drift'] = {key: drift.get(key) for key in ('status', 'psi', 'threshold', 'prediction_windows', 'labels_available')}
    return result


def _runtime_secret(name: str) -> str:
    """Read a project-scoped Mage secret without placing it in pipeline metadata."""
    from mage_ai.data_preparation.shared.secrets import get_secret_value
    from mage_ai.orchestration.constants import Entity
    from mage_ai.data_preparation.models.project import Project

    project = Project()
    return get_secret_value(
        name, entity=Entity.PROJECT, project_uuid=project.project_uuid, repo_name=project.repo_path
    ) or ''


@data_exporter
def run_candidate_retraining(frame, **kwargs):
    import logging
    import os

    # Mage secrets are rendered as template variables, not injected into os.environ.
    # Pass the encrypted-store value to the worker process only for this execution.
    token = kwargs.get('DATAFORGE_ANALYTICS_TOKEN') or _runtime_secret('DATAFORGE_ANALYTICS_TOKEN')
    worker_env = os.environ.copy()
    if token:
        worker_env['DATAFORGE_ANALYTICS_TOKEN'] = str(token)
    base = kwargs.get('DATAFORGE_ANALYTICS_URL')
    if base:
        worker_env['DATAFORGE_ANALYTICS_URL'] = str(base)
    worker_env.setdefault('DATAFORGE_ANALYTICS_URL', 'http://127.0.0.1:6790')
    return run_with_failure_alert(
        lambda: _run_candidate_retraining(frame, worker_env),
        worker_env.get('DATAFORGE_RETRAINING_ALERT_WEBHOOK', ''),
        worker_env.get('DATAFORGE_RETRAINING_ALERT_TOKEN', ''),
        logger=logging.getLogger(__name__),
    )


@test
def test_retraining_candidate_waits_for_approval(output):
    assert output['status'] in {'skipped_no_drift', 'skipped_insufficient_labels', 'pending_approval'}
    if output['status'] == 'skipped_insufficient_labels' and output.get('reason') == 'labels_unavailable':
        assert output['drift']['labels_available'] is False
    if output['status'] == 'pending_approval':
        assert output['drift']['status'] == 'drift'
        assert output['candidate']['promotion_status'] == 'pending_approval'
