"""Drift-gated candidate registration and explicitly approved promotion."""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import tempfile
import unicodedata
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

MIN_LABELS = 30
_UNSPECIFIED_ALIAS = object()


class PromotionCommitError(RuntimeError):
    """Describe a failed promotion commit and whether compensation was complete."""

    def __init__(self, outcome: str, compensation_failures: list[str] | None = None):
        failures = tuple(compensation_failures or ())
        self.outcome = outcome
        self.compensation_failures = failures
        reason = 'promotion_state_unknown' if outcome == 'unknown' else 'promotion_commit_failed'
        super().__init__(reason)


def _train_forecast_candidate(frame: pd.DataFrame, artifacts_dir: Path) -> dict:
    from train_forecast import main

    return main(input_frame=frame, candidate_only=True, artifacts_dir=artifacts_dir)


def run_candidate_retraining(drift_status: str, frame: pd.DataFrame, artifacts_dir: Path) -> dict:
    """Train/register a candidate only when an observed drift alert and labels exist."""
    if drift_status != "drift":
        return {"status": "skipped_no_drift", "drift_status": drift_status, "labeled_rows": len(frame)}
    if len(frame) < MIN_LABELS:
        return {"status": "skipped_insufficient_labels", "drift_status": drift_status, "labeled_rows": len(frame),
                "required_labels": MIN_LABELS}
    candidate = _train_forecast_candidate(frame, artifacts_dir)
    return {"status": "pending_approval", "drift_status": drift_status, "labeled_rows": len(frame),
            "candidate": candidate}


def _atomic_json(path: Path, payload: dict) -> None:
    _atomic_bytes(path, (json.dumps(payload, indent=2) + "\n").encode())


def _atomic_bytes(path: Path, payload: bytes) -> None:
    """Durably replace one artifact file without exposing a partial document."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        mode = path.stat().st_mode & 0o777
    except FileNotFoundError:
        mode = 0o600
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f'.{path.name}.', suffix='.tmp', dir=path.parent)
    try:
        os.fchmod(descriptor, mode)
        with os.fdopen(descriptor, 'wb') as handle:
            descriptor = -1
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass


def _candidate_wape_passes(metrics: dict) -> bool:
    """Require finite, non-negative WAPE values and a strict baseline win."""
    if not isinstance(metrics, dict):
        return False
    baseline, score = metrics.get('baseline_wape'), metrics.get('candidate_wape')
    valid_types = (int, float)
    if type(baseline) not in valid_types or type(score) not in valid_types:
        return False
    try:
        baseline_value, score_value = float(baseline), float(score)
    except (OverflowError, ValueError):
        return False
    if (not math.isfinite(baseline_value) or not math.isfinite(score_value) or
            baseline_value < 0 or score_value < 0):
        return False
    return score_value < baseline_value


def _candidate_feature_contract_is_valid(candidate: dict) -> bool:
    """Require the promoted model's feature schema and temporal cutoffs to be servable."""
    if candidate.get('model_name') == 'DataForgeDailyDemand':
        from demand_inference import (CUTOFF_POLICY, FEATURES, FEATURE_VERSION,
                                      HORIZON_DAYS, TARGET, TARGET_DEFINITION)
        metrics = candidate.get('metrics')
        if (not isinstance(metrics, dict) or
                candidate.get('feature_version') != FEATURE_VERSION or
                candidate.get('features') != FEATURES or
                candidate.get('target') != TARGET or
                candidate.get('target_definition') != TARGET_DEFINITION or
                candidate.get('horizon_days') != HORIZON_DAYS or
                candidate.get('cutoff_policy') != CUTOFF_POLICY or
                type(candidate.get('product_key')) is not int or
                candidate['product_key'] <= 0):
            return False
        try:
            first_observed = date.fromisoformat(candidate['first_observed_date'])
            train_end = date.fromisoformat(metrics['train_end'])
            test_start = date.fromisoformat(metrics['test_start'])
            test_end = date.fromisoformat(metrics['test_end'])
            observed = date.fromisoformat(candidate['last_observed_date'])
        except (KeyError, TypeError, ValueError, OverflowError):
            return False
        return (first_observed <= train_end and
                candidate.get('first_observed_date') == first_observed.isoformat() and
                candidate.get('holdout_start') == test_start.isoformat() and
                candidate.get('holdout_end') == test_end.isoformat() and
                test_start == train_end + timedelta(days=1) and
                test_end == observed and test_end >= test_start)
    if candidate.get('model_name') != 'DataForgeDailyRevenue':
        return False
    if (candidate.get('feature_version') != 'daily-revenue-lag-v1' or
            candidate.get('features') != ['day_index', 'day_of_week', 'lag_7', 'weekly_delta']):
        return False
    try:
        train_end = date.fromisoformat(candidate['train_end'])
        test_start = date.fromisoformat(candidate['test_start'])
        last_observed = date.fromisoformat(candidate['last_observed_date'])
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    return (train_end.isoformat() == candidate['train_end'] and
            test_start.isoformat() == candidate['test_start'] and
            last_observed.isoformat() == candidate['last_observed_date'] and
            test_start == train_end + timedelta(days=1) and
            last_observed >= test_start)


def _champion_alias_version(client, model_name: str) -> str | None:
    """Read the current champion alias, treating only a missing alias as None."""
    from mlflow.exceptions import MlflowException

    try:
        return str(client.get_model_version_by_alias(model_name, 'champion').version)
    except MlflowException as error:
        if (str(error.error_code) == 'INVALID_PARAMETER_VALUE' and
                'alias champion not found' in str(error)):
            return None
        raise


def promote_candidate(candidate_path: Path, approved_by: str | None,
                      expected_current_alias: str | None | object = _UNSPECIFIED_ALIAS,
                      acceptance_report_ref: str | None = None) -> dict:
    """Promote only against the explicitly observed MLflow champion alias revision."""
    candidate_path = candidate_path.resolve()
    original_candidate = candidate_path.read_bytes()
    candidate_digest = f'sha256:{hashlib.sha256(original_candidate).hexdigest()}'
    if acceptance_report_ref is not None and acceptance_report_ref != candidate_digest:
        raise ValueError('acceptance_report_mismatch')
    candidate = json.loads(original_candidate)
    artifacts_dir = Path(candidate["artifacts_dir"]).resolve()
    expected_candidate_dir = (artifacts_dir / "candidates").resolve()
    if candidate_path.parent != expected_candidate_dir or candidate.get("candidate_path") != str(candidate_path):
        raise ValueError("candidate_path_outside_artifact_directory")
    if candidate.get("promotion_status") != "pending_approval":
        raise ValueError("candidate_not_pending_approval")
    metrics = candidate.get("metrics", {})
    baseline = metrics.get("baseline_wape") if isinstance(metrics, dict) else None
    score = metrics.get("candidate_wape") if isinstance(metrics, dict) else None
    if not _candidate_wape_passes(metrics):
        return {"status": "blocked_metric_gate", "candidate_version": candidate.get("model_version"),
                "baseline_wape": baseline, "candidate_wape": score}
    if not isinstance(approved_by, str) or not approved_by.strip() or len(approved_by.strip()) > 120:
        return {"status": "awaiting_approval", "candidate_version": candidate["model_version"],
                "baseline_wape": baseline, "candidate_wape": score}
    actor = approved_by.strip()
    if any(unicodedata.category(char) == 'Cc' for char in actor):
        raise ValueError("invalid_approver_identity")
    if not _candidate_feature_contract_is_valid(candidate):
        raise ValueError('candidate_feature_contract_mismatch')
    if expected_current_alias is _UNSPECIFIED_ALIAS:
        return {"status": "alias_revision_required", "candidate_version": candidate["model_version"],
                "baseline_wape": baseline, "candidate_wape": score}
    if (expected_current_alias is not None and
            (isinstance(expected_current_alias, bool) or
             not isinstance(expected_current_alias, (str, int)) or
             not str(expected_current_alias).strip())):
        raise ValueError("invalid_expected_alias_revision")
    expected_alias = None if expected_current_alias is None else str(expected_current_alias).strip()

    lock_path = artifacts_dir / ".promotion.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        import mlflow
        from mlflow.tracking import MlflowClient

        if (acceptance_report_ref is not None and
                candidate_path.read_bytes() != original_candidate):
            raise ValueError('acceptance_report_mismatch')
        mlflow.set_tracking_uri(candidate["tracking_uri"])
        client = MlflowClient()
        version = client.get_model_version(candidate["model_name"], str(candidate["model_version"]))
        if version.run_id != candidate["run_id"]:
            raise ValueError("candidate_run_id_mismatch")
        previous_version = _champion_alias_version(client, candidate["model_name"])
        if (None if previous_version is None else str(previous_version)) != expected_alias:
            return {"status": "alias_revision_conflict", "candidate_version": candidate["model_version"],
                    "expected_current_alias": expected_alias,
                    "current_alias": None if previous_version is None else str(previous_version)}
        if (acceptance_report_ref is not None and
                candidate_path.read_bytes() != original_candidate):
            raise ValueError('acceptance_report_mismatch')
        approved_at = datetime.now(timezone.utc).isoformat()
        promoted = {**candidate, "promotion_status": "promoted", "promotion_approved_by": actor,
                    "promotion_approved_at": approved_at, "previous_model_version": previous_version,
                    "promotion_expected_alias": expected_alias}
        if acceptance_report_ref is not None:
            promoted['acceptance_report_ref'] = acceptance_report_ref
        manifest_name = ('demand_model.json' if candidate['model_name'] == 'DataForgeDailyDemand'
                         else 'forecast_model.json')
        manifest_path = artifacts_dir / manifest_name
        original_manifest = manifest_path.read_bytes() if manifest_path.is_file() else None
        if acceptance_report_ref is not None and candidate_path.read_bytes() != original_candidate:
            raise ValueError('acceptance_report_mismatch')
        tag_values = {
            "promotion.approved_by": actor,
            "promotion.approved_at": approved_at,
            "promotion.gate": "chronological_holdout_candidate_below_seasonal_naive",
        }
        original_tags = getattr(version, 'tags', {}) or {}
        if not isinstance(original_tags, dict):
            original_tags = {}
        original_tags = {key: original_tags.get(key) for key in tag_values}
        alias_attempted = False
        tags_attempted: list[str] = []
        try:
            for key, value in tag_values.items():
                tags_attempted.append(key)
                client.set_model_version_tag(candidate["model_name"],
                                             str(candidate["model_version"]), key, value)
            alias_attempted = True
            client.set_registered_model_alias(
                candidate["model_name"], "champion", str(candidate["model_version"]))
            committed_version = _champion_alias_version(client, candidate["model_name"])
            if committed_version != str(candidate["model_version"]):
                raise RuntimeError("promotion_alias_commit_mismatch")
            _atomic_json(manifest_path, promoted)
            _atomic_json(candidate_path, promoted)
        except Exception:
            compensation_errors = []
            try:
                if original_manifest is None:
                    manifest_path.unlink(missing_ok=True)
                else:
                    _atomic_bytes(manifest_path, original_manifest)
                _atomic_bytes(candidate_path, original_candidate)
            except Exception:
                compensation_errors.append('artifact_restore_failed')
            if alias_attempted:
                try:
                    if previous_version is None:
                        client.delete_registered_model_alias(candidate["model_name"], "champion")
                    else:
                        client.set_registered_model_alias(
                            candidate["model_name"], "champion", str(previous_version))
                    restored_version = _champion_alias_version(client, candidate["model_name"])
                    expected_restored_version = (
                        None if previous_version is None else str(previous_version))
                    if restored_version != expected_restored_version:
                        compensation_errors.append('alias_restore_failed')
                except Exception:
                    compensation_errors.append('alias_restore_failed')
            for key in reversed(tags_attempted):
                try:
                    previous_tag = original_tags[key]
                    if previous_tag is None:
                        client.delete_model_version_tag(
                            candidate["model_name"], str(candidate["model_version"]), key)
                    else:
                        client.set_model_version_tag(
                            candidate["model_name"], str(candidate["model_version"]), key, previous_tag)
                except Exception:
                    compensation_errors.append('tag_restore_failed')
            if compensation_errors:
                raise PromotionCommitError('unknown', compensation_errors) from None
            raise PromotionCommitError('not_promoted') from None
        audit_record = {"event": "model_promoted", "model_name": candidate["model_name"],
                        "candidate_version": candidate["model_version"],
                        "previous_version": previous_version, "approved_by": actor,
                        "expected_current_alias": expected_alias,
                        "approved_at": approved_at, "baseline_wape": baseline,
                        "candidate_wape": score}
        if acceptance_report_ref is not None:
            audit_record['acceptance_report_ref'] = acceptance_report_ref
        try:
            audit_path = artifacts_dir / "model_promotion_audit.jsonl"
            with audit_path.open("a") as audit:
                audit.write(json.dumps(audit_record, sort_keys=True) + "\n")
                audit.flush()
                os.fsync(audit.fileno())
        except OSError:
            audit_status = "write_failed"
        else:
            audit_status = "recorded"
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    return {"status": "promoted", "model_name": candidate["model_name"],
            "candidate_version": candidate["model_version"], "previous_version": previous_version,
            "approved_by": actor, "baseline_wape": baseline, "candidate_wape": score,
            "audit_status": audit_status}
