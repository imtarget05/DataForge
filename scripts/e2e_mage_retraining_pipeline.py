"""Execute the Mage pipeline against an injected drift alert without approval."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import mlflow
from mlflow.tracking import MlflowClient

ROOT = Path(__file__).resolve().parents[1]
MAGE = ROOT / '.venv/bin/mage'


class DriftHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        payload = json.dumps({'status': 'drift', 'psi': 0.71, 'threshold': 0.25,
                              'prediction_windows': 5, 'labels_available': False}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_args):
        pass


def main() -> int:
    synthetic_database = os.environ.get('DATAFORGE_E2E_SYNTHETIC_DATABASE_URL', '')
    if not synthetic_database:
        print(json.dumps({'result': 'BLOCKED',
                          'reason': 'dedicated_synthetic_warehouse_required'}))
        return 2
    configured_databases = {os.environ.get('DATAFORGE_DATABASE_URL', ''),
                            os.environ.get('DATAFORGE_SOURCE_DATABASE_URL', '')}
    if synthetic_database in configured_databases:
        print(json.dumps({'result': 'BLOCKED',
                          'reason': 'synthetic_warehouse_must_be_distinct'}))
        return 2
    if not MAGE.is_file():
        raise SystemExit('Mage venv is missing; install requirements.txt before this E2E')
    server = ThreadingHTTPServer(('127.0.0.1', 0), DriftHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with tempfile.TemporaryDirectory(prefix='dataforge-mage-retraining-') as temporary:
            artifacts = Path(temporary) / 'artifacts'
            tracking = Path(temporary) / 'mlflow.db'
            env = os.environ.copy()
            env.update({'DATAFORGE_ANALYTICS_TOKEN': 'synthetic-e2e-token',
                        'DATAFORGE_ANALYTICS_URL': f'http://127.0.0.1:{server.server_address[1]}',
                        'DATAFORGE_DATABASE_URL': synthetic_database,
                        'DATAFORGE_ARTIFACTS_DIR': str(artifacts),
                        'MLFLOW_TRACKING_URI': f'sqlite:///{tracking}',
                        'DATAFORGE_ML_PYTHON': sys.executable})
            manual = subprocess.run([str(MAGE), 'run', '.', 'forecast_training', '--test'],
                                    cwd=ROOT, env=env, capture_output=True, text=True, timeout=300)
            completed = subprocess.run([str(MAGE), 'run', '.', 'forecast_retraining', '--test'],
                                       cwd=ROOT, env=env, capture_output=True, text=True, timeout=300)
            candidates = list((artifacts / 'candidates').glob('*.json')) if (artifacts / 'candidates').is_dir() else []
            manifests = [json.loads(path.read_text()) for path in candidates]
            mlflow.set_tracking_uri(f'sqlite:///{tracking}')
            client = MlflowClient()
            try:
                client.get_model_version_by_alias('DataForgeDailyRevenue', 'champion')
                promoted = True
            except Exception:
                promoted = False
            scheduled_skip_observed = ('labels_unavailable' in completed.stdout or
                                       'labels_unavailable' in completed.stderr)
            passed = (manual.returncode == 0 and completed.returncode == 0 and len(candidates) == 1
                      and all(manifest.get('promotion_status') == 'pending_approval' for manifest in manifests)
                      and not promoted and scheduled_skip_observed)
            output = {'result': 'PASS' if passed else 'FAIL',
                      'manual_training_exit_code': manual.returncode, 'scheduled_pipeline_exit_code': completed.returncode,
                      'candidate_count': len(candidates),
                      'candidate_statuses': [manifest.get('promotion_status') for manifest in manifests],
                      'scheduled_retraining_skipped_without_labels': scheduled_skip_observed,
                      'champion_alias_created': promoted,
                      'mage_output_tail': '\n'.join(completed.stdout.splitlines()[-8:]),
                      'mage_error_tail': '\n'.join(completed.stderr.splitlines()[-8:])}
            print(json.dumps(output, sort_keys=True))
            return 0 if output['result'] == 'PASS' else 1
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


if __name__ == '__main__':
    raise SystemExit(main())
