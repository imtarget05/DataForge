"""Restore a synthetic KRaft broker snapshot without connecting to source Kafka."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import socket
import subprocess
import threading
import time
import uuid
from types import SimpleNamespace


SOURCE_CONTAINER = 'dataforge-kafka-1'
IMAGE = 'dataforge-kafka:4.4.0-r1'
PORT = 29093
MEMORY_LIMIT_MIB = 512
MIN_DOCKER_FREE_MIB = 1024
MIN_SWAP_FREE_MIB = 512
MIN_PRESSURE_FREE_PERCENT = 30
ABORT_PRESSURE_FREE_PERCENT = 25
ABORT_SWAP_FREE_MIB = 384
FIXTURE_TOPIC = 'dataforge-g03-synthetic-booking-events'
FIXTURE_GROUP = 'dataforge-g03-synthetic-reader'


def kafka_components() -> SimpleNamespace:
    """Load Kafka clients only for rehearsal paths that need a broker connection."""
    from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.admin import ConfigResource, ConfigResourceType, NewTopic
    from kafka.structs import OffsetAndMetadata

    return SimpleNamespace(
        KafkaAdminClient=KafkaAdminClient, KafkaConsumer=KafkaConsumer,
        KafkaProducer=KafkaProducer, TopicPartition=TopicPartition,
        ConfigResource=ConfigResource, ConfigResourceType=ConfigResourceType,
        NewTopic=NewTopic, OffsetAndMetadata=OffsetAndMetadata)


def run(args: list[str], *, timeout: int = 30, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=check)


def pressure_free_percent() -> float:
    output = run(['memory_pressure'], timeout=5).stdout
    match = re.search(r'System-wide memory free percentage:\s*([0-9.]+)%', output)
    if not match:
        raise RuntimeError('memory_pressure_unavailable')
    return float(match.group(1))


def swap_free_mib() -> float:
    output = run(['sysctl', 'vm.swapusage'], timeout=5).stdout
    match = re.search(r'free\s*=\s*([0-9.]+)M', output)
    if not match:
        raise RuntimeError('swap_usage_unavailable')
    return float(match.group(1))


def mib(value: str) -> float:
    value = value.strip()
    if value.endswith('GiB'):
        return float(value[:-3]) * 1024
    if value.endswith('MiB'):
        return float(value[:-3])
    if value.endswith('KiB'):
        return float(value[:-3]) / 1024
    return 0.0


def docker_memory() -> tuple[float, float]:
    total = int(run(['docker', 'info', '--format', '{{.MemTotal}}']).stdout.strip()) / (1024 * 1024)
    output = run(['docker', 'stats', '--no-stream', '--format', '{{.MemUsage}}']).stdout
    used = sum(mib(line.split('/', 1)[0]) for line in output.splitlines() if '/' in line)
    return total, used


def container_cpu(name: str) -> float:
    result = run(['docker', 'stats', '--no-stream', '--format', '{{.CPUPerc}}', name], timeout=5, check=False)
    match = re.search(r'([0-9.]+)%', result.stdout)
    return float(match.group(1)) if result.returncode == 0 and match else 0.0


def container_memory(name: str) -> float:
    result = run(['docker', 'stats', '--no-stream', '--format', '{{.MemUsage}}', name], timeout=5, check=False)
    return mib(result.stdout.split('/', 1)[0]) if result.returncode == 0 and '/' in result.stdout else 0.0


def fixture_records() -> list[tuple[bytes, bytes]]:
    return [
        (f'g03-event-{index:03d}'.encode(), json.dumps({
            'event_id': f'g03-event-{index:03d}',
            'booking_id': f'synthetic-booking-{index:03d}',
            'event_type': 'paid' if index % 2 else 'cancelled',
            'amount_cents': index * 125,
            'currency_code': 'USD',
            'event_time': f'2026-01-{index:02d}T12:00:00+00:00',
        }, sort_keys=True, separators=(',', ':')).encode())
        for index in range(1, 11)
    ]


def digest(records: list[tuple[int, bytes | None, bytes | None, list]]) -> str:
    h = hashlib.sha256()
    for partition, key, value, headers in records:
        normalized = {
            'partition': partition,
            'key': base64.b64encode(key).decode() if key is not None else None,
            'value': base64.b64encode(value).decode() if value is not None else None,
            'headers': [[name, base64.b64encode(item).decode() if item is not None else None]
                        for name, item in (headers or [])],
        }
        h.update(json.dumps(normalized, sort_keys=True, separators=(',', ':')).encode())
        h.update(b'\n')
    return h.hexdigest()


def read_fixture(bootstrap: str) -> list[tuple[int, bytes | None, bytes | None, list]]:
    kafka = kafka_components()
    consumer = kafka.KafkaConsumer(bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False,
                                   auto_offset_reset='earliest', consumer_timeout_ms=1000,
                                   request_timeout_ms=5000)
    partitions = consumer.partitions_for_topic(FIXTURE_TOPIC)
    if not partitions:
        consumer.close()
        raise RuntimeError('synthetic_fixture_topic_missing')
    assigned = [kafka.TopicPartition(FIXTURE_TOPIC, part) for part in sorted(partitions)]
    consumer.assign(assigned)
    beginnings = consumer.beginning_offsets(assigned)
    ends = consumer.end_offsets(assigned)
    for tp in assigned:
        consumer.seek(tp, beginnings[tp])
    records = []
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline and any(consumer.position(tp) < ends[tp] for tp in assigned):
        for _, messages in consumer.poll(timeout_ms=500, max_records=1000).items():
            records.extend((message.partition, message.key, message.value, message.headers or [])
                           for message in messages)
    complete = all(consumer.position(tp) >= ends[tp] for tp in assigned)
    consumer.close()
    if not complete:
        raise RuntimeError('synthetic_fixture_consume_timeout')
    return sorted(records, key=lambda row: (row[0], row[1] or b''))


def kafka_env(cluster_id: str) -> list[str]:
    values = {
        'CLUSTER_ID': cluster_id,
        'KAFKA_NODE_ID': '1',
        'KAFKA_PROCESS_ROLES': 'broker,controller',
        'KAFKA_LISTENERS': 'INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:19092,CONTROLLER://0.0.0.0:9093',
        'KAFKA_ADVERTISED_LISTENERS': 'INTERNAL://g03-kafka:9092,EXTERNAL://127.0.0.1:29093',
        'KAFKA_CONTROLLER_LISTENER_NAMES': 'CONTROLLER',
        'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP': 'CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT',
        'KAFKA_INTER_BROKER_LISTENER_NAME': 'INTERNAL',
        'KAFKA_CONTROLLER_QUORUM_VOTERS': '1@g03-kafka:9093',
        'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR': '1',
        'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR': '1',
        'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR': '1',
        'KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS': '0',
        'KAFKA_NUM_PARTITIONS': '1',
        'KAFKA_LOG_DIRS': '/var/lib/kafka/data',
        'KAFKA_HEAP_OPTS': '-Xms64m -Xmx256m',
    }
    return [item for key, value in values.items() for item in ('-e', f'{key}={value}')]


class Guard:
    def __init__(self, run_id: str, active_name: list[str], active_id: list[str]):
        self.run_id = run_id
        self.active_name = active_name
        self.active_id = active_id
        self.stop_event = threading.Event()
        self.abort_reason: str | None = None
        self.min_pressure = 100.0
        self.min_swap = float('inf')
        self.max_source_cpu = 0.0
        self.max_broker_memory = 0.0
        self.source_cpu_hot = 0
        self.thread = threading.Thread(target=self.monitor, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def monitor(self) -> None:
        while not self.stop_event.wait(1.0):
            try:
                pressure = pressure_free_percent()
                swap = swap_free_mib()
                source_cpu = container_cpu(SOURCE_CONTAINER)
                broker_memory = container_memory(self.active_name[0]) if self.active_name[0] else 0.0
                self.min_pressure = min(self.min_pressure, pressure)
                self.min_swap = min(self.min_swap, swap)
                self.max_source_cpu = max(self.max_source_cpu, source_cpu)
                self.max_broker_memory = max(self.max_broker_memory, broker_memory)
                self.source_cpu_hot = self.source_cpu_hot + 1 if source_cpu >= 75 else 0
                if pressure < ABORT_PRESSURE_FREE_PERCENT:
                    self.abort_reason = 'host_memory_pressure'
                elif swap < ABORT_SWAP_FREE_MIB:
                    self.abort_reason = 'host_swap_free_below_floor'
                elif self.source_cpu_hot >= 3:
                    self.abort_reason = 'source_broker_cpu_pressure'
                elif broker_memory > 480:
                    self.abort_reason = 'rehearsal_broker_memory_guard'
                if self.abort_reason:
                    name = self.active_name[0]
                    if name and self.active_id[0] and owned_container(name, self.active_id[0], self.run_id):
                        run(['docker', 'stop', '--time', '10', name], timeout=15, check=False)
                    self.stop_event.set()
                    return
            except Exception:
                self.abort_reason = 'resource_monitor_failed'
                self.stop_event.set()
                return

    def check(self) -> None:
        if self.abort_reason:
            raise RuntimeError(self.abort_reason)


def labels(run_id: str) -> list[str]:
    return ['--label', 'com.dataforge.rehearsal=g03-synthetic', '--label', f'com.dataforge.run-id={run_id}']


def inspect_resource(kind: str, name: str, runner=run) -> dict | None:
    result = runner(['docker', kind, 'inspect', name], check=False)
    if result.returncode:
        return None
    try:
        return json.loads(result.stdout)[0]
    except (ValueError, IndexError, TypeError):
        return None


def owned_container(name: str, expected_id: str, run_id: str, runner=run) -> bool:
    data = inspect_resource('container', name, runner)
    return bool(data and data.get('Name', '').lstrip('/') == name and data.get('Id') == expected_id and
                data.get('Config', {}).get('Labels', {}).get('com.dataforge.rehearsal') == 'g03-synthetic' and
                data.get('Config', {}).get('Labels', {}).get('com.dataforge.run-id') == run_id)


def owned_volume(name: str, run_id: str, runner=run) -> bool:
    data = inspect_resource('volume', name, runner)
    return bool(data and data.get('Name') == name and data.get('Driver') == 'local' and
                data.get('Labels', {}).get('com.dataforge.rehearsal') == 'g03-synthetic' and
                data.get('Labels', {}).get('com.dataforge.run-id') == run_id)


def owned_network(name: str, expected_id: str, run_id: str, runner=run) -> bool:
    data = inspect_resource('network', name, runner)
    options = (data or {}).get('Options', {})
    return bool(data and data.get('Name') == name and data.get('Id') == expected_id and
                data.get('Driver') == 'bridge' and not data.get('Internal') and
                options.get('com.docker.network.bridge.enable_ip_masquerade') == 'false' and
                options.get('com.docker.network.bridge.enable_icc') == 'false' and
                data.get('Labels', {}).get('com.dataforge.rehearsal') == 'g03-synthetic' and
                data.get('Labels', {}).get('com.dataforge.run-id') == run_id)


def network_members_match(name: str, network_id: str, run_id: str,
                          expected_container_ids: set[str], runner=run) -> bool:
    data = inspect_resource('network', name, runner)
    if not data or not owned_network(name, network_id, run_id, runner):
        return False
    return set((data.get('Containers') or {}).keys()) == expected_container_ids


def remove_container_if_owned(name: str, expected_id: str, run_id: str, runner=run) -> bool:
    if not owned_container(name, expected_id, run_id, runner):
        return False
    result = runner(['docker', 'container', 'rm', '-f', name], check=False)
    return result.returncode == 0 and inspect_resource('container', name, runner) is None


def remove_volume_if_owned(name: str, run_id: str, runner=run) -> bool:
    if not owned_volume(name, run_id, runner):
        return False
    result = runner(['docker', 'volume', 'rm', name], check=False)
    return result.returncode == 0 and inspect_resource('volume', name, runner) is None


def remove_network_if_owned(name: str, expected_id: str, run_id: str, runner=run) -> bool:
    if not owned_network(name, expected_id, run_id, runner):
        return False
    result = runner(['docker', 'network', 'rm', name], check=False)
    return result.returncode == 0 and inspect_resource('network', name, runner) is None


def cleanup_resources(run_id: str, network: str, network_id: str,
                      containers: dict[str, str], volumes: list[str], runner=run) -> dict:
    identities_match = all(owned_container(name, expected_id, run_id, runner)
                           for name, expected_id in containers.items())
    identities_match = identities_match and all(owned_volume(name, run_id, runner) for name in volumes)
    identities_match = identities_match and owned_network(network, network_id, run_id, runner)
    if not identities_match:
        return {'containers_removed': [], 'volumes_removed': [], 'network_removed': False,
                'cleanup_identity_ok': False}
    removed_containers = []
    removed_volumes = []
    for name, expected_id in containers.items():
        if not remove_container_if_owned(name, expected_id, run_id, runner):
            return {'containers_removed': removed_containers, 'volumes_removed': removed_volumes,
                    'network_removed': False, 'cleanup_identity_ok': False}
        removed_containers.append(name)
    for name in volumes:
        if not remove_volume_if_owned(name, run_id, runner):
            return {'containers_removed': removed_containers, 'volumes_removed': removed_volumes,
                    'network_removed': False, 'cleanup_identity_ok': False}
        removed_volumes.append(name)
    network_removed = remove_network_if_owned(network, network_id, run_id, runner)
    if not network_removed:
        return {'containers_removed': removed_containers, 'volumes_removed': removed_volumes,
                'network_removed': False, 'cleanup_identity_ok': False}
    return {'containers_removed': removed_containers, 'volumes_removed': removed_volumes,
            'network_removed': network_removed, 'cleanup_identity_ok': True}


def wait_ready(bootstrap: str, guard: Guard) -> None:
    kafka_admin_client = kafka_components().KafkaAdminClient
    deadline = time.monotonic() + 60
    last_error_class = 'none'
    while time.monotonic() < deadline:
        guard.check()
        name = guard.active_name[0]
        expected_id = guard.active_id[0]
        if name and expected_id and owned_container(name, expected_id, guard.run_id):
            state = inspect_resource('container', name)
            if state and not state.get('State', {}).get('Running'):
                raise RuntimeError(f'isolated_broker_start_failed:{startup_failure_category(name, state)}')
        try:
            admin = kafka_admin_client(bootstrap_servers=bootstrap,
                                       client_id='dataforge-g03-synthetic',
                                       request_timeout_ms=1500)
            admin.list_topics()
            admin.close()
            return
        except Exception as error:
            last_error_class = type(error).__name__
            time.sleep(0.5)
    name, expected_id = guard.active_name[0], guard.active_id[0]
    category = 'identity_unverified'
    if name and expected_id and owned_container(name, expected_id, guard.run_id):
        state = inspect_resource('container', name)
        if state:
            category = startup_failure_category(name, state)
    raise RuntimeError(f'isolated_broker_start_timeout:{category}:{last_error_class}')


def startup_failure_category(name: str, state: dict) -> str:
    status = state.get('State', {})
    if status.get('OOMKilled') or status.get('ExitCode') == 137:
        return 'memory_limit'
    try:
        logs = run(['docker', 'logs', '--tail', '80', name], timeout=3, check=False).stdout.lower()
    except subprocess.TimeoutExpired:
        logs = ''
    if 'permission denied' in logs:
        return 'storage_permission'
    if 'address already in use' in logs or 'bind failed' in logs:
        return 'listener_bind'
    if 'outofmemoryerror' in logs or 'unable to create native thread' in logs:
        return 'jvm_memory'
    if 'invalid configuration' in logs or 'configexception' in logs or 'configuration error' in logs:
        return 'kafka_configuration'
    if not status.get('Running'):
        return 'container_exited'
    for port, category in ((9092, 'internal_listener_unready'), (19092, 'external_listener_unready')):
        command = ('awk -v target=%04X '
                   '\'$4 == "0A" { n=split($2, address, ":"); if (toupper(address[n]) == target) found=1 } '
                   'END { exit !found }\' /proc/net/tcp /proc/net/tcp6') % port
        try:
            listener = run(['docker', 'exec', name, '/bin/sh', '-c', command], timeout=3, check=False)
        except subprocess.TimeoutExpired:
            return category.replace('_unready', '_docker_exec_timeout')
        if listener.returncode:
            return category
    try:
        with socket.create_connection(('127.0.0.1', PORT), timeout=2):
            return 'external_port_reachable_broker_api_unready'
    except OSError:
        return 'external_port_unreachable'


def start_broker(name: str, volume: str, network: str, cluster_id: str, run_id: str,
                 image_id: str, bootstrap: str, guard: Guard,
                 created_containers: dict[str, str], active_id: list[str]) -> str:
    network_data = inspect_resource('network', network)
    if (not owned_volume(volume, run_id) or not network_data or
            not network_members_match(network, network_data['Id'], run_id, set())):
        raise RuntimeError('temporary_resource_identity_mismatch')
    args = ['docker', 'run', '-d', '--pull=never', '--name', name, *labels(run_id),
            '--network', network, '--network-alias', 'g03-kafka',
            '--memory', f'{MEMORY_LIMIT_MIB}m', '--memory-swap', f'{MEMORY_LIMIT_MIB}m', '--cpus', '1.0',
            '-p', f'127.0.0.1:{PORT}:19092', '-v', f'{volume}:/var/lib/kafka/data',
            *kafka_env(cluster_id), image_id]
    container_id = run(args, timeout=30).stdout.strip()
    created_containers[name] = container_id
    guard.active_name[0] = name
    active_id[0] = container_id
    wait_ready(bootstrap, guard)
    if not owned_container(name, container_id, run_id):
        raise RuntimeError('started_container_identity_mismatch')
    network_data = inspect_resource('network', network)
    if not network_data or not network_members_match(network, network_data['Id'], run_id, {container_id}):
        raise RuntimeError('temporary_network_membership_mismatch')
    return container_id


def quorum_status(name: str) -> str:
    try:
        result = run(['docker', 'exec', name, '/opt/kafka/bin/kafka-metadata-quorum.sh',
                      '--bootstrap-server', 'localhost:9092', 'describe', '--status'],
                     timeout=25, check=False)
    except subprocess.TimeoutExpired:
        return 'command_timeout'
    if result.returncode:
        return 'command_failed'
    leader = re.search(r'^LeaderId:\s*1\s*$', result.stdout, re.MULTILINE)
    cluster = re.search(r'^ClusterId:\s*\S+\s*$', result.stdout, re.MULTILINE)
    return 'healthy' if leader and cluster else 'status_contract_mismatch'


def quorum_ok(name: str) -> bool:
    return quorum_status(name) == 'healthy'


def create_synthetic_state(bootstrap: str, guard: Guard) -> tuple[str, str]:
    kafka = kafka_components()
    admin = kafka.KafkaAdminClient(bootstrap_servers=bootstrap, client_id='dataforge-g03-fixture',
                                   request_timeout_ms=5000)
    admin.create_topics([kafka.NewTopic(FIXTURE_TOPIC, num_partitions=1, replication_factor=1,
                                        topic_configs={'cleanup.policy': 'delete'})], timeout_ms=10000,
                        wait_for_metadata=True)
    producer = kafka.KafkaProducer(bootstrap_servers=bootstrap, acks='all', retries=3,
                                   request_timeout_ms=5000)
    fixtures = fixture_records()
    for key, value in fixtures:
        guard.check()
        producer.send(FIXTURE_TOPIC, partition=0, key=key, value=value,
                      headers=[('fixture', b'synthetic-g03')]).get(timeout=10)
    producer.flush(timeout=10)
    producer.close()
    records = read_fixture(bootstrap)
    expected = [(0, key, value, [('fixture', b'synthetic-g03')]) for key, value in fixtures]
    before_hash = digest(expected)
    if len(records) != len(fixtures) or digest(records) != before_hash:
        raise RuntimeError('synthetic_seed_record_verification_failed')
    consumer = kafka.KafkaConsumer(bootstrap_servers=bootstrap, group_id=FIXTURE_GROUP,
                                   enable_auto_commit=False, request_timeout_ms=5000)
    consumer.assign([kafka.TopicPartition(FIXTURE_TOPIC, 0)])
    consumer.commit(offsets={kafka.TopicPartition(FIXTURE_TOPIC, 0):
                             kafka.OffsetAndMetadata(len(fixtures), 'synthetic-g03')})
    consumer.close()
    admin.close()
    return before_hash, str(len(fixtures))


def verify_restored(bootstrap: str, guard: Guard, expected_hash: str, expected_records: int) -> dict:
    kafka = kafka_components()
    guard.check()
    admin = kafka.KafkaAdminClient(bootstrap_servers=bootstrap, client_id='dataforge-g03-verify',
                                   request_timeout_ms=5000)
    description = admin.describe_topics([FIXTURE_TOPIC])[0]
    configs = admin.describe_configs([
        kafka.ConfigResource(kafka.ConfigResourceType.TOPIC, FIXTURE_TOPIC)])
    topic_metadata_ok = description.get('error_code') == 0 and len(description.get('partitions', [])) == 1
    topic_config_ok = configs['topic'][FIXTURE_TOPIC]['cleanup.policy']['value'] == 'delete'
    records = read_fixture(bootstrap)
    offset_response = admin.list_group_offsets(FIXTURE_GROUP)
    group_offsets = offset_response.get(FIXTURE_GROUP, {})
    offset = group_offsets.get(kafka.TopicPartition(FIXTURE_TOPIC, 0))
    group_offset_ok = offset is not None and offset.offset == expected_records
    admin.close()
    return {
        'kraft_quorum_restored': quorum_ok(guard.active_name[0]),
        'topic_metadata_restored': topic_metadata_ok and topic_config_ok,
        'synthetic_records_restored': len(records) == expected_records and digest(records) == expected_hash,
        'group_offset_restored': group_offset_ok,
        'records': len(records),
        'record_sha256_matches': digest(records) == expected_hash,
        'group_offset': offset.offset if offset is not None else None,
    }


def main() -> int:
    run_id = uuid.uuid4().hex[:12]
    network = f'dataforge-g03-net-{run_id}'
    seed_volume = f'dataforge-g03-seed-data-{run_id}'
    snapshot_volume = f'dataforge-g03-snapshot-{run_id}'
    seed_name = f'dataforge-g03-broker-seed-{run_id}'
    restore_name = f'dataforge-g03-broker-restore-{run_id}'
    helper_name = f'dataforge-g03-copy-{run_id}'
    active_name = ['']
    active_id = ['']
    guard = Guard(run_id, active_name, active_id)
    result: dict = {'result': 'FAIL', 'run_id': run_id, 'source_records_read': 0,
                    'source_volume_mounted': False, 'source_network_attached': False,
                    'source_cluster_mutated': False, 'connector_config_read': False}
    created_network = created_seed_volume = created_snapshot_volume = False
    network_id = ''
    created_containers: dict[str, str] = {}
    try:
        # Fail before inspecting or creating any Docker resource if kafka-python is absent.
        kafka_components()
        run(['docker', 'image', 'inspect', IMAGE])
        source_state = json.loads(run(['docker', 'inspect', SOURCE_CONTAINER]).stdout)[0]
        if not source_state['State']['Running']:
            raise RuntimeError('active_source_broker_identity_state_invalid')
        source_volumes = {mount['Name'] for mount in source_state['Mounts'] if mount.get('Name')}
        if not source_volumes:
            raise RuntimeError('active_source_volume_identity_unavailable')
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', PORT))
        total_mib, used_mib = docker_memory()
        pressure = pressure_free_percent()
        swap = swap_free_mib()
        if (total_mib - used_mib) < MIN_DOCKER_FREE_MIB:
            raise RuntimeError('docker_memory_free_below_preflight_floor')
        if pressure < MIN_PRESSURE_FREE_PERCENT:
            raise RuntimeError('host_memory_pressure_preflight_floor')
        if swap < MIN_SWAP_FREE_MIB:
            raise RuntimeError('host_swap_free_preflight_floor')
        image_id = run(['docker', 'image', 'inspect', IMAGE, '--format', '{{.Id}}']).stdout.strip()
        cluster_id = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip('=')
        if len({network, seed_volume, snapshot_volume, seed_name, restore_name, helper_name}) != 6:
            raise RuntimeError('generated_temporary_names_not_unique')
        if run(['docker', 'network', 'inspect', network], check=False).returncode == 0 or \
                run(['docker', 'volume', 'inspect', seed_volume], check=False).returncode == 0 or \
                run(['docker', 'volume', 'inspect', snapshot_volume], check=False).returncode == 0 or any(
                    run(['docker', 'container', 'inspect', name], check=False).returncode == 0
                    for name in (seed_name, restore_name, helper_name)):
            raise RuntimeError('generated_temporary_name_already_exists')
        network_id = run(['docker', 'network', 'create', '--driver', 'bridge',
                          '--opt', 'com.docker.network.bridge.enable_ip_masquerade=false',
                          '--opt', 'com.docker.network.bridge.enable_icc=false',
                          *labels(run_id), network]).stdout.strip()
        created_network = True
        seed_vol = run(['docker', 'volume', 'create', *labels(run_id), seed_volume]).stdout.strip()
        created_seed_volume = True
        snap_vol = run(['docker', 'volume', 'create', *labels(run_id), snapshot_volume]).stdout.strip()
        created_snapshot_volume = True
        actual_network_name = run(['docker', 'network', 'inspect', network,
                                   '--format', '{{.Name}}']).stdout.strip()
        if actual_network_name != network or seed_vol != seed_volume or snap_vol != snapshot_volume:
            raise RuntimeError('temporary_resource_name_mismatch')
        if not owned_network(network, network_id, run_id) or not owned_volume(seed_volume, run_id) or \
                not owned_volume(snapshot_volume, run_id):
            raise RuntimeError('temporary_resource_label_mismatch')
        current_networks = source_state['NetworkSettings']['Networks']
        source_network_ids = {item.get('NetworkID') for item in current_networks.values()}
        if (network in current_networks or network_id in source_network_ids or
                seed_volume in source_volumes or snapshot_volume in source_volumes):
            raise RuntimeError('temporary_resource_overlaps_source')
        network_state = json.loads(run(['docker', 'network', 'inspect', network]).stdout)[0]
        if network_state.get('Internal') or network_state.get('Driver') != 'bridge' or \
                not network_members_match(network, network_id, run_id, set()):
            raise RuntimeError('isolated_network_preflight_failed')
        result.update({'preflight_passed': True, 'image_local': True,
                       'network_isolated': True, 'network_isolated_from_source': True,
                       'network_egress_nat_disabled': True, 'port': PORT,
                       'docker_free_memory_mib_at_start': round(total_mib - used_mib, 1),
                       'host_pressure_free_percent_at_start': pressure,
                       'host_swap_free_mib_at_start': round(swap, 1),
                       'memory_limit_mib': MEMORY_LIMIT_MIB})
        guard.start()
        active_name[0] = seed_name
        seed_container_id = start_broker(seed_name, seed_volume, network, cluster_id, run_id, image_id,
                                         f'127.0.0.1:{PORT}', guard, created_containers, active_id)
        seed_hash, record_count = create_synthetic_state(f'127.0.0.1:{PORT}', guard)
        seed_quorum = quorum_status(seed_name)
        if seed_quorum != 'healthy':
            raise RuntimeError(f'synthetic_seed_kraft_quorum_{seed_quorum}')
        run(['docker', 'stop', '--time', '30', seed_name], timeout=40)
        if not owned_container(seed_name, seed_container_id, run_id):
            raise RuntimeError('stopped_seed_identity_mismatch')
        active_name[0] = ''
        active_id[0] = ''
        helper_args = ['docker', 'run', '-d', '--pull=never', '--name', helper_name,
                       *labels(run_id), '--network', 'none', '--user', '0:0',
                       '--memory', '128m', '--memory-swap', '128m', '--cpus', '0.5', '--pids-limit', '64',
                       '-v', f'{seed_volume}:/source:ro', '-v', f'{snapshot_volume}:/snapshot',
                       '--entrypoint', '/bin/sh', image_id, '-c', 'cp -a /source/. /snapshot/']
        helper_id = run(helper_args, timeout=30).stdout.strip()
        created_containers[helper_name] = helper_id
        helper_exit = run(['docker', 'wait', helper_name], timeout=30).stdout.strip()
        if helper_exit != '0' or not owned_container(helper_name, helper_id, run_id):
            raise RuntimeError('synthetic_volume_copy_failed')
        result['synthetic_volume_snapshot_copied'] = True
        if not owned_container(seed_name, seed_container_id, run_id):
            raise RuntimeError('seed_container_identity_mismatch_before_removal')
        if not remove_container_if_owned(seed_name, seed_container_id, run_id):
            raise RuntimeError('seed_container_cleanup_identity_mismatch')
        created_containers.pop(seed_name, None)
        active_name[0] = restore_name
        restore_container_id = start_broker(restore_name, snapshot_volume, network, cluster_id, run_id, image_id,
                                            f'127.0.0.1:{PORT}', guard, created_containers, active_id)
        result.update(verify_restored(f'127.0.0.1:{PORT}', guard, seed_hash, int(record_count)))
        if not all(result.get(key) for key in ('kraft_quorum_restored', 'topic_metadata_restored',
                                                'synthetic_records_restored', 'group_offset_restored')):
            raise RuntimeError('synthetic_broker_restore_verification_failed')
        result['result'] = 'PASS'
        result['fixture_records'] = int(record_count)
        result['source_restore_proven'] = False
        result['connect_internal_topics_restored'] = False
        result['production_rto_rpo_proven'] = False
    except Exception as error:
        result['failure_class'] = type(error).__name__
        result['blocker'] = str(error) if str(error).startswith(('host_', 'docker_', 'active_', 'isolated_', 'generated_', 'temporary_', 'source_', 'synthetic_', 'stopped_', 'seed_', 'restore_')) else 'rehearsal_failed'
    finally:
        guard.stop_event.set()
        if guard.thread.is_alive():
            guard.thread.join(timeout=2)
        cleanup = {'containers_removed': [], 'volumes_removed': [], 'network_removed': False,
                   'cleanup_identity_ok': True}
        if created_network and network_id:
            cleanup = cleanup_resources(run_id, network, network_id, created_containers,
                                        [name for name, was_created in
                                         ((seed_volume, created_seed_volume),
                                          (snapshot_volume, created_snapshot_volume)) if was_created])
        elif created_seed_volume or created_snapshot_volume or created_containers:
            cleanup['cleanup_identity_ok'] = False
        result['cleanup'] = cleanup
        result['memory_min_pressure_free_percent'] = round(guard.min_pressure, 1) if guard.min_pressure != 100.0 else None
        result['memory_min_swap_free_mib'] = round(guard.min_swap, 1) if guard.min_swap != float('inf') else None
        result['source_broker_max_cpu_percent'] = round(guard.max_source_cpu, 1)
        result['rehearsal_broker_max_memory_mib'] = round(guard.max_broker_memory, 1)
    print(json.dumps(result, sort_keys=True))
    return 0 if result['result'] == 'PASS' and result['cleanup']['cleanup_identity_ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
