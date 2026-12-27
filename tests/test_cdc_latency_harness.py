"""The timed CDC drill must run Mage against the warehouse it validates."""
from __future__ import annotations

import os
import unittest
from subprocess import CompletedProcess
from unittest.mock import patch

from scripts import e2e_cdc_event_to_gold_latency as latency


class CdcLatencyHarnessTest(unittest.TestCase):
    def test_mage_receives_the_same_warehouse_and_import_path_as_the_harness(self) -> None:
        with patch.object(latency, 'SINK_URL', 'postgresql://fixture/isolated_warehouse'), \
             patch.object(latency.subprocess, 'run', return_value=CompletedProcess([], 0)) as run:
            latency.run_mart()

        env = run.call_args.kwargs['env']
        self.assertEqual(env['DATAFORGE_DATABASE_URL'], 'postgresql://fixture/isolated_warehouse')
        self.assertIn(str(latency.ROOT), env['PYTHONPATH'].split(os.pathsep))
        self.assertEqual(run.call_args.args[0][-3:], ['.', 'cdc_revenue_mart', '--test'])


if __name__ == '__main__':
    unittest.main()
