"""An empty batch input must not replace the published Gold snapshot."""
import os
import runpy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd


EXPORTER = Path(__file__).resolve().parents[1] / 'data_exporters' / 'export_revenue_mart.py'


class BatchExportEmptyGuardTests(unittest.TestCase):
    def test_empty_batch_stops_before_file_or_database_write(self):
        export = runpy.run_path(
            str(EXPORTER), init_globals={'data_exporter': lambda function: function}
        )['export_revenue_mart']
        empty = pd.DataFrame(columns=[
            'booking_id', 'event_date', 'booking_status', 'amount_cents',
            'currency_code', 'source_events',
        ])
        with tempfile.TemporaryDirectory() as directory, \
                patch.dict(os.environ, {'DATAFORGE_DATABASE_URL': 'postgresql://unused'}), \
                patch('psycopg2.connect') as connect:
            previous = Path.cwd()
            try:
                os.chdir(directory)
                with self.assertRaisesRegex(ValueError, 'empty_batch_snapshot'):
                    export(empty)
                self.assertFalse((Path(directory) / 'artifacts').exists())
            finally:
                os.chdir(previous)
        connect.assert_not_called()


if __name__ == '__main__':
    unittest.main()
