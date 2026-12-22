import os
import subprocess
import sys

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test


@data_loader
def ingest_spark_cdc(**kwargs):
    env = os.environ.copy()
    env.pop('SPARK_CHECKPOINT', None)
    subprocess.run([sys.executable, '-m', 'scripts.spark_cdc'], env=env,
                   check=True, timeout=1800)
    return {'topic': env['SPARK_CDC_TOPIC'], 'completed': True}


@test
def check_ingestion(result):
    assert result['completed'] and result['topic']
