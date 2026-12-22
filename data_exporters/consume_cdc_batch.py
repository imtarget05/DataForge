import json
import os
import subprocess
import sys
from pathlib import Path

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter, test

@data_exporter
def consume_cdc_batch(config, **kwargs):
    root = Path.cwd()
    command = [
        sys.executable, str(root / 'scripts/cdc_consumer.py'),
        '--max-records', str(config['max_records']),
        '--idle-timeout', str(config['idle_timeout']),
    ]
    environment = os.environ.copy()
    completed = subprocess.run(command, cwd=root, env=environment, capture_output=True, text=True,
                               timeout=max(30, int(config['idle_timeout']) + 20))
    if completed.returncode:
        raise RuntimeError(f"CDC sink failed with exit code {completed.returncode}")
    events = [json.loads(line) for line in completed.stdout.splitlines() if line.startswith('{')]
    return {'events_consumed': len(events), 'last_offset': events[-1]['offset'] if events else None}

@test
def test_sink_result(result):
    assert result['events_consumed'] >= 0
