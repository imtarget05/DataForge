import hashlib
import json
import re
import unittest
from pathlib import Path

import yaml

from infra.forecast.render import render


class DeploymentTests(unittest.TestCase):
    def test_inference_base_image_is_pinned_by_registry_digest(self):
        dockerfile = Path(__file__).resolve().parents[1] / 'infra/forecast/Dockerfile'
        base_lines = [line for line in dockerfile.read_text().splitlines()
                      if line.startswith('FROM ')]
        self.assertEqual(len(base_lines), 1)
        self.assertRegex(base_lines[0],
                         r'^FROM python:3\.12-slim@sha256:[0-9a-f]{64}$')

    def test_release_rolls_both_immutable_references(self):
        previous = set()
        for version in (1, 2):
            raw = json.dumps({
                'model_name': 'DataForgeDailyRevenue', 'model_version': version,
                'run_id': f'run-{version}',
                'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
                'feature_version': 'daily-revenue-lag-v1',
                'last_observed_date': '2026-12-20', 'next_day_index': 210,
                'weights': [0.1, 0.2, 0.3, 0.4], 'intercept': 2.0,
            }).encode()
            digest = hashlib.sha256(raw).hexdigest()
            output = render(raw, digest, 'dataforge-forecast:test')
            bundle, identity, deploy, service = yaml.safe_load_all(output)
            names = {item['metadata']['name'] for item in (bundle, identity)}
            self.assertTrue(previous.isdisjoint(names))
            previous = names
            self.assertTrue(bundle['immutable'] and identity['immutable'])
            self.assertEqual(identity['data']['MODEL_SHA256'], digest)
            self.assertEqual(bundle['data']['model.json'].encode(), raw)
            pod = deploy['spec']['template']
            self.assertEqual(service['spec']['selector'], pod['metadata']['labels'])
            self.assertEqual(service['spec']['type'], 'ClusterIP')
            self.assertFalse(pod['spec']['automountServiceAccountToken'])
            self.assertTrue(pod['spec']['securityContext']['runAsNonRoot'])
            self.assertEqual(pod['spec']['securityContext']['seccompProfile']['type'], 'RuntimeDefault')
            self.assertEqual(deploy['spec']['strategy']['rollingUpdate']['maxUnavailable'], 0)
            container = pod['spec']['containers'][0]
            self.assertFalse(container['securityContext']['allowPrivilegeEscalation'])
            self.assertTrue(container['securityContext']['readOnlyRootFilesystem'])
            self.assertEqual(container['securityContext']['capabilities']['drop'], ['ALL'])
            self.assertTrue(container['volumeMounts'][0]['readOnly'])
            self.assertEqual(container['env'][2]['valueFrom']['secretKeyRef']['name'], 'forecast-auth')
            self.assertNotIn('value', container['env'][2])
            self.assertEqual(container['envFrom'][0]['configMapRef']['name'], identity['metadata']['name'])
            self.assertEqual(pod['spec']['volumes'][0]['configMap']['name'], bundle['metadata']['name'])
            self.assertEqual(container['readinessProbe']['httpGet']['path'], '/readyz')
            self.assertEqual(container['livenessProbe']['httpGet']['path'], '/healthz')
            self.assertEqual(set(container['resources']['limits']), {'cpu','memory'})
            with self.assertRaises(ValueError):
                render(raw + b' ', digest, 'dataforge-forecast:test')

    def test_digest_valid_but_incompatible_bundle_is_rejected_before_manifest_render(self):
        valid = {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 1,
            'run_id': 'synthetic-run',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
            'last_observed_date': '2026-12-20', 'next_day_index': 210,
            'weights': [0.1, 0.2, 0.3, 0.4], 'intercept': 2.0,
        }
        invalid = (
            {'features': ['lag_7', 'day_index', 'day_of_week', 'weekly_delta']},
            {'model_name': 'OtherModel'},
            {'run_id': '../other-model'},
            {'next_day_index': True},
            {'weights': [float('nan'), 0.2, 0.3, 0.4]},
            {'intercept': float('inf')},
            {'last_observed_date': '2026-12-20T00:00:00Z'},
        )
        for mutation in invalid:
            with self.subTest(mutation=mutation):
                candidate = {**valid, **mutation}
                raw = json.dumps(candidate).encode()
                digest = hashlib.sha256(raw).hexdigest()
                with self.assertRaisesRegex(ValueError, 'release bundle contract mismatch'):
                    render(raw, digest, 'dataforge-forecast:test')

    def test_render_rejects_invalid_local_image_reference(self):
        raw = json.dumps({
            'model_name': 'DataForgeDailyRevenue', 'model_version': 1,
            'run_id': 'synthetic-run',
            'features': ['day_index', 'day_of_week', 'lag_7', 'weekly_delta'],
            'feature_version': 'daily-revenue-lag-v1',
            'last_observed_date': '2026-12-20', 'next_day_index': 210,
            'weights': [0.1, 0.2, 0.3, 0.4], 'intercept': 2.0,
        }).encode()
        digest = hashlib.sha256(raw).hexdigest()
        for image in ('python:3.12', 'dataforge-forecast:latest!', 'dataforge-forecast:' + 'a' * 65):
            with self.subTest(image=image), self.assertRaisesRegex(ValueError, 'local image tag required'):
                render(raw, digest, image)
