import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd

from data_exporters.consume_cdc_batch import consume_cdc_batch
from data_exporters.register_forecast_model import register_forecast_model


class ExporterFailureRedactionTests(unittest.TestCase):
    def test_cdc_sink_failure_reports_exit_code_without_stderr(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(Path, 'cwd', return_value=Path(temporary)), \
                patch('subprocess.run', return_value=Mock(returncode=7, stderr='synthetic secret')):
            with self.assertRaisesRegex(RuntimeError, 'exit code 7') as raised:
                consume_cdc_batch({'max_records': 1, 'idle_timeout': 1})
        self.assertNotIn('synthetic secret', str(raised.exception))

    def test_forecast_trainer_failure_reports_exit_code_without_stderr(self):
        frame = pd.DataFrame({'event_date': ['2026-12-21'], 'revenue_cents': [10]})
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(Path, 'cwd', return_value=Path(temporary)), \
                patch.dict(os.environ, {'DATAFORGE_ARTIFACTS_DIR': temporary}), \
                patch('subprocess.run', return_value=Mock(returncode=8, stderr='synthetic secret')):
            with self.assertRaisesRegex(RuntimeError, 'exit code 8') as raised:
                register_forecast_model(frame)
        self.assertNotIn('synthetic secret', str(raised.exception))


if __name__ == '__main__':
    unittest.main()
