import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts.check_forecast_kind import kubectl


class KindGuard(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.config = Path(temp.name) / 'forecast-kubeconfig'
        env = patch.dict(os.environ, {'RUNNER_TEMP': temp.name, 'KUBECONFIG': str(self.config),
                                      'GITHUB_ACTIONS': 'true'})
        env.start()
        self.addCleanup(env.stop)

    def config_for(self, *urls):
        self.config.write_text(json.dumps({'clusters': [
            {'name': 'kind-dataforge-demo', 'cluster': {'server': url}} for url in urls]}))

    def test_runner_only(self):
        os.environ.pop('GITHUB_ACTIONS')
        with self.assertRaises(RuntimeError):
            kubectl('get', 'pods')

    def test_no_user_configuration(self):
        os.environ['KUBECONFIG'] = '/not-the-runner-config'
        with self.assertRaises(RuntimeError):
            kubectl('get', 'pods')

    def test_refuse_non_local_or_ambiguous_clusters(self):
        for urls in [('https://cloud.invalid:6443',),
                     ('https://127.0.0.1:39421', 'https://cloud.invalid:6443')]:
            self.config_for(*urls)
            with self.assertRaises(RuntimeError):
                kubectl('get', 'pods')

    def test_explicit_scope(self):
        self.config_for('https://127.0.0.1:39421')
        self.assertEqual(kubectl('get', 'pods'), [
            'kubectl', '--kubeconfig', str(self.config), '--context', 'kind-dataforge-demo',
            '-n', 'dataforge', 'get', 'pods'])
