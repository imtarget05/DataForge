import os

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader, test

@data_loader
def load_cdc_batch_config(**kwargs):
    return {
        'max_records': int(os.getenv('DATAFORGE_CDC_MAX_RECORDS', '100')),
        'idle_timeout': float(os.getenv('DATAFORGE_CDC_IDLE_TIMEOUT', '2')),
    }

@test
def test_config(config):
    assert config['max_records'] >= 0
    assert config['idle_timeout'] > 0
