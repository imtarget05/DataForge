"""Register the local Debezium PostgreSQL source connector."""
import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen

base = os.getenv('DEBEZIUM_CONNECT_URL', 'http://127.0.0.1:8083').rstrip('/')
connector = {
    'name': 'dataforge-booking-cdc',
    'config': {
        'connector.class': 'io.debezium.connector.postgresql.PostgresConnector',
        'database.hostname': 'postgres',
        'database.port': '5432',
        'database.user': 'dataforge',
        'database.password': os.getenv('DATAFORGE_POSTGRES_PASSWORD', 'dataforge_local_only'),
        'database.dbname': 'dataforge',
        'topic.prefix': 'dataforge',
        'plugin.name': 'pgoutput',
        'slot.name': 'dataforge_booking_slot',
        'publication.name': 'dataforge_booking_publication',
        'publication.autocreate.mode': 'filtered',
        'table.include.list': 'public.booking_events',
        'snapshot.mode': 'initial',
        'tombstones.on.delete': 'true',
        'include.schema.changes': 'false',
        'key.converter': 'org.apache.kafka.connect.json.JsonConverter',
        'key.converter.schemas.enable': 'false',
        'value.converter': 'org.apache.kafka.connect.json.JsonConverter',
        'value.converter.schemas.enable': 'false',
    },
}
url = f"{base}/connectors/{connector['name']}/config"
body = json.dumps(connector['config']).encode()
request = Request(url, data=body, method='PUT', headers={'Content-Type': 'application/json'})
try:
    with urlopen(request, timeout=20) as response:
        result = json.loads(response.read())
        result.get('config', {}).pop('database.password', None)
        print(json.dumps({'status': response.status, 'connector': connector['name'], 'result': result}, indent=2))
except HTTPError as error:
    print(error.read().decode(), flush=True)
    raise
