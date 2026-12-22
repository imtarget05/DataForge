"""Export a trusted local MLflow champion to an immutable inference bundle."""
from datetime import date
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from analytics_server import _load_verified_forecast_model


FEATURES = ['day_index', 'day_of_week', 'lag_7', 'weekly_delta']


def _validate_manifest(manifest):
    if not isinstance(manifest, dict):
        raise ValueError('manifest_contract_mismatch')
    if (manifest.get('model_name') != 'DataForgeDailyRevenue' or
            type(manifest.get('model_version')) is not int or manifest['model_version'] < 1 or
            not isinstance(manifest.get('run_id'), str) or
            not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', manifest['run_id']) or
            manifest.get('features') != FEATURES or
            manifest.get('feature_version') != 'daily-revenue-lag-v1' or
            type(manifest.get('next_day_index')) is not int or manifest['next_day_index'] < 14 or
            not isinstance(manifest.get('tracking_uri'), str) or not manifest['tracking_uri']):
        raise ValueError('manifest_contract_mismatch')
    last_observed = manifest.get('last_observed_date')
    if not isinstance(last_observed, str):
        raise ValueError('manifest_contract_mismatch')
    try:
        parsed_date = date.fromisoformat(last_observed)
    except ValueError as error:
        raise ValueError('manifest_contract_mismatch') from error
    if parsed_date.isoformat() != last_observed:
        raise ValueError('manifest_contract_mismatch')


def export_release(manifest_path: Path, output: Path):
    from mlflow.tracking import MlflowClient
    from sklearn.linear_model import LinearRegression
    m = json.loads(manifest_path.read_text())
    if not isinstance(m, dict):
        raise ValueError('manifest_contract_mismatch')
    if m.get('promotion_status') != 'promoted' or not m.get('promotion_approved_by'):
        raise ValueError('approval_required')
    _validate_manifest(m)
    client = MlflowClient(tracking_uri=m['tracking_uri'])
    champion = client.get_model_version_by_alias(m['model_name'], 'champion')
    metrics = client.get_run(m['run_id']).data.metrics
    if (champion.run_id != m['run_id'] or str(champion.version) != str(m['model_version'])
            or champion.tags.get('promotion.approved_by') != m['promotion_approved_by']
            or champion.tags.get('promotion.approved_at') != m['promotion_approved_at']
            or not 0 <= metrics['candidate_wape'] < metrics['baseline_wape']):
        raise ValueError('champion_mismatch')
    model = _load_verified_forecast_model(m)
    if type(model) is not LinearRegression or list(model.feature_names_in_) != m['features']:
        raise ValueError('unsupported_model')
    bundle = {k: m[k] for k in ('run_id', 'model_name', 'model_version', 'features',
                                'feature_version', 'last_observed_date', 'next_day_index')}
    bundle.update(weights=model.coef_.tolist(), intercept=float(model.intercept_))
    data = json.dumps(bundle, sort_keys=True, allow_nan=False).encode()
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f'.{output.name}.', suffix='.tmp', dir=output.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, 'wb') as dest:
            dest.write(data)
            dest.flush()
            os.fsync(dest.fileno())
        # A same-directory hard link publishes the complete bytes atomically
        # and fails if any file (including a symlink) already occupies output.
        os.link(temporary, output)
        try:
            directory_fd = os.open(output.parent, os.O_RDONLY)
        except OSError:
            directory_fd = None
        if directory_fd is not None:
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)
    return hashlib.sha256(data).hexdigest()


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('manifest', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    print(export_release(args.manifest, args.output))
