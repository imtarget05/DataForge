"""Exercise isolated demand approval gates and MLflow alias commit."""
from __future__ import annotations

import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import analytics_server
from retraining import promote_candidate
from train_demand_forecast import MODEL_NAME, synthetic_demand_fixture, train_candidate


def main() -> int:
    if os.environ.get('MLFLOW_TRACKING_URI'):
        raise RuntimeError('demand_promotion_e2e_requires_isolated_tracking')
    with tempfile.TemporaryDirectory(prefix='dataforge-demand-promotion-') as root:
        revenue_manifest = Path(root) / 'forecast_model.json'
        revenue_sentinel = json.dumps({'model_name': 'DataForgeDailyRevenue',
                                       'model_version': 41}).encode()
        revenue_manifest.write_bytes(revenue_sentinel)
        candidate = train_candidate(synthetic_demand_fixture(), Path(root),
                                    source='synthetic_fixture')
        path = Path(candidate['candidate_path'])
        digest = 'sha256:' + hashlib.sha256(path.read_bytes()).hexdigest()
        if promote_candidate(path, None, None)['status'] != 'awaiting_approval':
            raise AssertionError('demand_missing_approval_not_blocked')
        if (Path(root) / 'demand_model.json').exists():
            raise AssertionError('demand_manifest_written_without_approval')
        try:
            promote_candidate(path, 'synthetic-reviewer', None,
                              acceptance_report_ref='sha256:' + '0' * 64)
        except ValueError as error:
            if str(error) != 'acceptance_report_mismatch':
                raise
        else:
            raise AssertionError('demand_digest_mismatch_not_rejected')
        conflict = promote_candidate(path, 'synthetic-reviewer', '9',
                                     acceptance_report_ref=digest)
        if conflict['status'] != 'alias_revision_conflict':
            raise AssertionError('demand_alias_revision_not_checked')
        command = subprocess.run(
            [sys.executable, '-m', 'scripts.promote_demand_candidate', str(path),
             '--approved-by', 'synthetic-reviewer',
             '--expected-current-alias', 'none',
             '--acceptance-report-ref', digest],
            cwd=Path(__file__).resolve().parents[1], capture_output=True,
            text=True, timeout=30,
        )
        if command.returncode:
            raise AssertionError('demand_operator_promotion_failed: '
                                 + command.stderr[-400:])
        result = json.loads(command.stdout.strip().splitlines()[-1])
        manifest = json.loads((Path(root) / 'demand_model.json').read_text())
        if (result['status'] != 'promoted' or result['audit_status'] != 'recorded' or
                revenue_manifest.read_bytes() != revenue_sentinel or
                manifest['model_name'] != MODEL_NAME or
                manifest['promotion_status'] != 'promoted' or
                manifest['model_version'] != candidate['model_version'] or
                manifest['acceptance_report_ref'] != digest):
            raise AssertionError('demand_promotion_state_mismatch')
        import mlflow
        client = mlflow.MlflowClient(tracking_uri=manifest['tracking_uri'])
        alias = client.get_model_version_by_alias(MODEL_NAME, 'champion')
        if str(alias.version) != str(manifest['model_version']):
            raise AssertionError('demand_promotion_alias_mismatch')
        fixture = synthetic_demand_fixture()
        history_end = fixture.date_key.iloc[-1]
        payload = json.dumps({
            'product_key': int(fixture.product_key.iloc[-1]),
            'date': (history_end + timedelta(days=1)).isoformat(),
            'history_start_date': (history_end - timedelta(days=13)).isoformat(),
            'history_end_date': history_end.isoformat(),
            'history': [int(units) for units in fixture.ordered_units.tail(14)],
        }).encode()
        statuses = []
        readiness_statuses = []

        def start_response(status, _headers):
            statuses.append(status)

        def start_readiness(status, _headers):
            readiness_statuses.append(status)

        environ = {
            'PATH_INFO': '/v1/predict/demand', 'REQUEST_METHOD': 'POST',
            'CONTENT_LENGTH': str(len(payload)), 'wsgi.input': io.BytesIO(payload),
            'HTTP_AUTHORIZATION': 'Bearer synthetic-demand-token',
        }
        with patch('analytics_server.TOKEN', 'synthetic-demand-token'), \
                patch.dict(os.environ, {'DATAFORGE_ARTIFACTS_DIR': root}):
            response_body = b''.join(analytics_server.application(environ, start_response))
            readiness_body = b''.join(analytics_server.application({
                'PATH_INFO': '/readyz/demand', 'REQUEST_METHOD': 'GET',
            }, start_readiness))
        response = json.loads(response_body)
        readiness = json.loads(readiness_body)
        if (statuses != ['200 OK'] or response.get('model_name') != MODEL_NAME or
                readiness_statuses != ['200 OK'] or readiness != {'status': 'ready'} or
                response.get('model_version') != manifest['model_version'] or
                response.get('feature_version') != manifest['feature_version'] or
                response.get('target_date') != (history_end + timedelta(days=1)).isoformat() or
                not isinstance(response.get('prediction_units'), (int, float)) or
                response['prediction_units'] < 0):
            raise AssertionError('demand_serving_e2e_mismatch')
        print(json.dumps({
            'result': 'PASS', 'model_name': MODEL_NAME,
            'version': manifest['model_version'], 'approval': 'synthetic_fixture',
            'missing_approval': 'blocked', 'digest_mismatch': 'rejected',
            'stale_alias': 'conflict', 'audit_status': result['audit_status'],
            'revenue_manifest_unchanged': True, 'serving': 'PASS',
            'readiness': 'PASS',
            'target_date': response['target_date'],
        }, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
