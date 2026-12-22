"""Inject a drift signal and prove promotion waits for approval and quality gates."""
from __future__ import annotations

import hashlib
import io
import json
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import mlflow
import pandas as pd
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from retraining import promote_candidate, run_candidate_retraining
from analytics_server import application


def champion_version(client: MlflowClient) -> str | None:
    try:
        return client.get_model_version_by_alias('DataForgeDailyRevenue', 'champion').version
    except MlflowException as error:
        if error.error_code == 'INVALID_PARAMETER_VALUE' and 'alias champion not found' in str(error):
            return None
        raise


def promote_via_wsgi(candidate: dict, candidate_path: Path, expected_alias: str | None,
                     token: str | None = 'synthetic-model-admin-token') -> tuple[str, dict]:
    raw = json.dumps({
        'run_id': candidate['run_id'],
        'expected_current_alias': expected_alias,
        'acceptance_report_ref': f'sha256:{hashlib.sha256(candidate_path.read_bytes()).hexdigest()}',
    }).encode()
    statuses = []

    def start_response(status, _headers):
        statuses.append(status)

    environ = {
        'REQUEST_METHOD': 'POST',
        'PATH_INFO': f"/v1/models/{candidate['model_name']}/promote",
        'QUERY_STRING': '',
        'CONTENT_LENGTH': str(len(raw)),
        'wsgi.input': io.BytesIO(raw),
    }
    if token:
        environ['HTTP_AUTHORIZATION'] = f'Bearer {token}'
    with patch.dict(os.environ, {
            'DATAFORGE_ARTIFACTS_DIR': str(candidate_path.parents[1]),
            'DATAFORGE_MODEL_ADMIN_TOKEN': 'synthetic-model-admin-token',
            'DATAFORGE_MODEL_ADMIN_IDENTITY': 'synthetic-reviewer'}, clear=False):
        body = b''.join(application(environ, start_response))
    return statuses[-1], json.loads(body)


def main() -> int:
    frame = pd.read_csv(ROOT / 'fixtures/forecast_daily_revenue.csv', parse_dates=['event_date'])
    with tempfile.TemporaryDirectory(prefix='dataforge-retraining-') as temporary:
        artifacts = Path(temporary) / 'artifacts'
        tracking_uri = f'sqlite:///{Path(temporary) / "mlflow.db"}'
        os.environ['MLFLOW_TRACKING_URI'] = tracking_uri
        result = run_candidate_retraining('drift', frame, artifacts)
        candidate = result['candidate']
        candidate_path = Path(candidate['candidate_path'])
        mlflow.set_tracking_uri(tracking_uri)
        client = MlflowClient()
        before_approval = champion_version(client)
        pending = promote_candidate(candidate_path, None, before_approval)
        after_missing_approval = champion_version(client)

        candidate_data = json.loads(candidate_path.read_text())
        candidate_data['metrics']['candidate_wape'] = candidate_data['metrics']['baseline_wape']
        candidate_path.write_text(json.dumps(candidate_data))
        metric_gate = promote_candidate(candidate_path, 'synthetic-reviewer', before_approval)
        after_failed_metric_gate = champion_version(client)
        candidate_path.write_text(json.dumps(candidate, indent=2) + '\n')
        unauthenticated_http_status, _ = promote_via_wsgi(
            candidate, candidate_path, before_approval, token=None)
        invalid_admin_http_status, _ = promote_via_wsgi(
            candidate, candidate_path, before_approval, token='untrusted-token')
        after_denied_http_requests = champion_version(client)
        promotion_http_status, approved = promote_via_wsgi(candidate, candidate_path, before_approval)
        after_approval = champion_version(client)
        promoted_manifest = json.loads(candidate_path.read_text())

        output = {
            'result': 'PASS', 'injected_drift_status': result['drift_status'],
            'labeled_rows': result['labeled_rows'], 'candidate_version': candidate['model_version'],
            'feature_version': candidate.get('feature_version'),
            'promoted_feature_version': promoted_manifest.get('feature_version'),
            'promoted_cutoffs_match_candidate': all(
                promoted_manifest.get(key) == candidate.get(key)
                for key in ('train_end', 'test_start', 'last_observed_date')),
            'candidate_improved_baseline': candidate['metrics']['candidate_wape'] < candidate['metrics']['baseline_wape'],
            'champion_before_approval': before_approval, 'missing_approval_status': pending['status'],
            'champion_after_missing_approval': after_missing_approval,
            'failed_metric_gate_status': metric_gate['status'],
            'champion_after_failed_metric_gate': after_failed_metric_gate,
            'approved_status': approved['status'], 'champion_after_approval': after_approval,
            'promotion_http_status': promotion_http_status,
            'unauthenticated_promotion_http_status': unauthenticated_http_status,
            'invalid_admin_promotion_http_status': invalid_admin_http_status,
            'champion_after_denied_http_requests': after_denied_http_requests,
            'promotion_audit_status': approved.get('audit_status'),
            'promotion_alias_matches_candidate': str(after_approval) == str(candidate['model_version']),
            'approval_actor': approved.get('approved_by'),
            'audit_events': len((artifacts / 'model_promotion_audit.jsonl').read_text().splitlines()),
        }
        passed = (result['status'] == 'pending_approval' and output['candidate_improved_baseline']
                  and output['feature_version'] == 'daily-revenue-lag-v1'
                  and output['promoted_feature_version'] == output['feature_version']
                  and output['promoted_cutoffs_match_candidate']
                  and pending['status'] == 'awaiting_approval' and before_approval is None
                  and after_missing_approval is None and metric_gate['status'] == 'blocked_metric_gate'
                  and after_failed_metric_gate is None and promotion_http_status == '200 OK'
                  and unauthenticated_http_status == '401 Unauthorized'
                  and invalid_admin_http_status == '401 Unauthorized'
                  and after_denied_http_requests is None
                  and approved['status'] == 'promoted'
                  and approved.get('audit_status') == 'recorded'
                  and output['promotion_alias_matches_candidate'] and output['audit_events'] == 1)
        if not passed:
            output['result'] = 'FAIL'
        print(json.dumps(output, sort_keys=True))
        return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
