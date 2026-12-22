"""Generate local kind manifests with content-addressed config from an approved export."""
import argparse
from datetime import date
import hashlib
import json
import math
from pathlib import Path
import re

import yaml


FEATURES = ['day_index', 'day_of_week', 'lag_7', 'weekly_delta']


def _validate_bundle(bundle):
    if not isinstance(bundle, dict):
        raise ValueError('release bundle contract mismatch')
    if (bundle.get('model_name') != 'DataForgeDailyRevenue' or
            type(bundle.get('model_version')) is not int or bundle['model_version'] < 1 or
            not isinstance(bundle.get('run_id'), str) or
            not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', bundle['run_id']) or
            bundle.get('features') != FEATURES or
            bundle.get('feature_version') != 'daily-revenue-lag-v1' or
            type(bundle.get('next_day_index')) is not int or bundle['next_day_index'] < 14 or
            not isinstance(bundle.get('weights'), list) or len(bundle['weights']) != len(FEATURES) or
            any(type(value) not in (int, float) or not math.isfinite(value)
                for value in bundle['weights']) or
            type(bundle.get('intercept')) not in (int, float) or
            not math.isfinite(bundle['intercept'])):
        raise ValueError('release bundle contract mismatch')
    last_observed = bundle.get('last_observed_date')
    if not isinstance(last_observed, str):
        raise ValueError('release bundle contract mismatch')
    try:
        parsed = date.fromisoformat(last_observed)
    except ValueError as error:
        raise ValueError('release bundle contract mismatch') from error
    if parsed.isoformat() != last_observed:
        raise ValueError('release bundle contract mismatch')


def render(raw, digest, image):
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError('release digest mismatch')
    if not re.fullmatch(r'dataforge-forecast:[a-z0-9-]{1,64}', image):
        raise ValueError('local image tag required')
    bundle = json.loads(raw)
    _validate_bundle(bundle)
    deployment, service = yaml.safe_load_all(Path(__file__).with_name('deployment.yaml').read_text())
    spec = deployment['spec']['template']['spec']
    container = spec['containers'][0]
    container['image'] = image
    name = 'forecast-' + digest[:24]
    spec['volumes'][0]['configMap']['name'] = name + '-bundle'
    container['envFrom'][0]['configMapRef']['name'] = name + '-identity'
    identity = dict(MODEL_VERSION=str(bundle['model_version']), MODEL_RUN_ID=bundle['run_id'],
                    MODEL_SHA256=digest)
    configs = [dict(apiVersion='v1', kind='ConfigMap', immutable=True,
                    metadata=dict(name=name + suffix), data=data)
               for suffix, data in [('-bundle', {'model.json':raw.decode()}), ('-identity', identity)]]
    return yaml.safe_dump_all([*configs, deployment, service], sort_keys=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('bundle', type=Path)
    parser.add_argument('digest')
    parser.add_argument('image')
    args = parser.parse_args()
    print(render(args.bundle.read_bytes(), args.digest, args.image))
