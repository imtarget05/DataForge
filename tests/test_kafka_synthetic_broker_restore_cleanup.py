"""Mock-only checks for fail-closed ownership and cleanup of G03 resources."""
from __future__ import annotations

import contextlib
import io
import json
import subprocess
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts import e2e_kafka_synthetic_broker_restore as restore


RUN_ID = 'fixture-run-1234'


class FakeDocker:
    def __init__(self) -> None:
        self.resources = {
            ('container', 'seed-broker'): {
                'Id': 'container-id-good', 'Name': '/seed-broker',
                'Config': {'Labels': {'com.dataforge.rehearsal': 'g03-synthetic',
                                      'com.dataforge.run-id': RUN_ID}},
            },
            ('volume', 'seed-data'): {
                'Name': 'seed-data', 'Driver': 'local',
                'Labels': {'com.dataforge.rehearsal': 'g03-synthetic',
                           'com.dataforge.run-id': RUN_ID},
            },
            ('network', 'isolated-net'): {
                'Id': 'network-id-good', 'Name': 'isolated-net', 'Driver': 'bridge', 'Internal': False,
                'Options': {'com.docker.network.bridge.enable_ip_masquerade': 'false',
                            'com.docker.network.bridge.enable_icc': 'false'},
                'Labels': {'com.dataforge.rehearsal': 'g03-synthetic',
                           'com.dataforge.run-id': RUN_ID},
            },
        }
        self.calls: list[list[str]] = []

    def __call__(self, args, *, timeout=30, check=True):
        self.calls.append(args)
        if len(args) >= 4 and args[0] == 'docker' and args[2] == 'inspect':
            kind, name = args[1], args[3]
            resource = self.resources.get((kind, name))
            return subprocess.CompletedProcess(args, 0 if resource else 1,
                                                json.dumps([resource]) if resource else '', '')
        if len(args) >= 4 and args[0] == 'docker' and args[2] in {'rm'}:
            kind, name = args[1], args[-1]
            existed = self.resources.pop((kind, name), None) is not None
            return subprocess.CompletedProcess(args, 0 if existed else 1, name if existed else '', '')
        return subprocess.CompletedProcess(args, 2, '', 'unexpected mocked command')


class CleanupIdentityTests(unittest.TestCase):
    def test_missing_kafka_client_fails_before_any_docker_command(self):
        with patch.object(restore, 'kafka_components',
                          side_effect=ModuleNotFoundError('kafka')), \
                patch.object(restore, 'run') as docker, \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(restore.main(), 1)
        docker.assert_not_called()

    def test_pressure_abort_stops_only_identity_verified_rehearsal_container(self):
        guard = restore.Guard(RUN_ID, ['seed-broker'], ['container-id-good'])
        with patch.object(guard.stop_event, 'wait', return_value=False), \
                patch.object(restore, 'pressure_free_percent', return_value=24.9), \
                patch.object(restore, 'swap_free_mib', return_value=500), \
                patch.object(restore, 'container_cpu', return_value=0), \
                patch.object(restore, 'container_memory', return_value=300), \
                patch.object(restore, 'owned_container', return_value=True), \
                patch.object(restore, 'run') as docker:
            guard.monitor()
        self.assertEqual(guard.abort_reason, 'host_memory_pressure')
        docker.assert_called_once_with(
            ['docker', 'stop', '--time', '10', 'seed-broker'], timeout=15, check=False)

    def test_source_name_is_never_stopped_without_rehearsal_run_identity(self):
        guard = restore.Guard(RUN_ID, [restore.SOURCE_CONTAINER], ['source-container-id'])
        with patch.object(guard.stop_event, 'wait', return_value=False), \
                patch.object(restore, 'pressure_free_percent', return_value=24.9), \
                patch.object(restore, 'swap_free_mib', return_value=500), \
                patch.object(restore, 'container_cpu', return_value=0), \
                patch.object(restore, 'container_memory', return_value=300), \
                patch.object(restore, 'owned_container', return_value=False) as owned, \
                patch.object(restore, 'run') as docker:
            guard.monitor()
        self.assertEqual(guard.abort_reason, 'host_memory_pressure')
        owned.assert_called_once_with(restore.SOURCE_CONTAINER, 'source-container-id', RUN_ID)
        docker.assert_not_called()

    def test_swap_and_broker_memory_abort_thresholds_are_fail_closed(self):
        cases = (
            (25.0, 383.9, 300, 'host_swap_free_below_floor'),
            (25.0, 384.0, 480.1, 'rehearsal_broker_memory_guard'),
        )
        for pressure, swap, broker_memory, expected in cases:
            with self.subTest(expected=expected):
                guard = restore.Guard(RUN_ID, ['seed-broker'], ['container-id-good'])
                with patch.object(guard.stop_event, 'wait', return_value=False), \
                        patch.object(restore, 'pressure_free_percent', return_value=pressure), \
                        patch.object(restore, 'swap_free_mib', return_value=swap), \
                        patch.object(restore, 'container_cpu', return_value=0), \
                        patch.object(restore, 'container_memory', return_value=broker_memory), \
                        patch.object(restore, 'owned_container', return_value=True), \
                        patch.object(restore, 'run') as docker:
                    guard.monitor()
                self.assertEqual(guard.abort_reason, expected)
                docker.assert_called_once_with(
                    ['docker', 'stop', '--time', '10', 'seed-broker'], timeout=15, check=False)

    def test_source_cpu_abort_requires_three_consecutive_hot_samples(self):
        guard = restore.Guard(RUN_ID, ['seed-broker'], ['container-id-good'])
        with patch.object(guard.stop_event, 'wait', side_effect=[False] * 6), \
                patch.object(restore, 'pressure_free_percent', return_value=40), \
                patch.object(restore, 'swap_free_mib', return_value=500), \
                patch.object(restore, 'container_cpu', side_effect=[80, 80, 70, 80, 80, 80]), \
                patch.object(restore, 'container_memory', return_value=300), \
                patch.object(restore, 'owned_container', return_value=True), \
                patch.object(restore, 'run') as docker:
            guard.monitor()
        self.assertEqual(guard.abort_reason, 'source_broker_cpu_pressure')
        self.assertEqual(guard.source_cpu_hot, 3)
        docker.assert_called_once_with(
            ['docker', 'stop', '--time', '10', 'seed-broker'], timeout=15, check=False)

    def test_quorum_status_requires_leader_and_cluster_id(self):
        output = 'ClusterId: synthetic-cluster\nLeaderId: 1\nLeaderEpoch: 2\n'
        with patch.object(restore, 'run', return_value=subprocess.CompletedProcess([], 0, output, '')):
            self.assertEqual(restore.quorum_status('synthetic-only'), 'healthy')
        with patch.object(restore, 'run', return_value=subprocess.CompletedProcess(
                [], 0, 'ClusterId: synthetic-cluster\nLeaderId: -1\n', '')):
            self.assertEqual(restore.quorum_status('synthetic-only'), 'status_contract_mismatch')
        with patch.object(restore, 'run', return_value=subprocess.CompletedProcess([], 1, '', '')):
            self.assertEqual(restore.quorum_status('synthetic-only'), 'command_failed')
        with patch.object(restore, 'run', side_effect=subprocess.TimeoutExpired(['docker'], 25)):
            self.assertEqual(restore.quorum_status('synthetic-only'), 'command_timeout')

    def test_wait_ready_uses_supported_kafka_admin_configuration(self):
        admin = Mock()
        kafka_admin_client = Mock(return_value=admin)
        components = SimpleNamespace(KafkaAdminClient=kafka_admin_client)
        guard = SimpleNamespace(
            check=Mock(), active_name=['seed-broker'], active_id=['container-id-good'], run_id=RUN_ID)
        with patch.object(restore, 'kafka_components',
                          return_value=components), \
                patch.object(restore, 'owned_container', return_value=True), \
                patch.object(restore, 'inspect_resource', return_value={'State': {'Running': True}}):
            restore.wait_ready('127.0.0.1:29093', guard)
        kafka_admin_client.assert_called_once_with(
            bootstrap_servers='127.0.0.1:29093',
            client_id='dataforge-g03-synthetic',
            request_timeout_ms=1500)
        admin.list_topics.assert_called_once_with()
        admin.close.assert_called_once_with()

    def test_exact_resource_type_name_id_and_run_label_are_removed(self):
        docker = FakeDocker()
        result = restore.cleanup_resources(
            RUN_ID, 'isolated-net', 'network-id-good',
            {'seed-broker': 'container-id-good'}, ['seed-data'], runner=docker)
        self.assertTrue(result['cleanup_identity_ok'])
        self.assertEqual(result['containers_removed'], ['seed-broker'])
        self.assertEqual(result['volumes_removed'], ['seed-data'])
        self.assertTrue(result['network_removed'])
        self.assertFalse(docker.resources)

    def test_wrong_container_id_or_label_fails_closed_without_deletion(self):
        for mismatch in ('id', 'label'):
            with self.subTest(mismatch=mismatch):
                docker = FakeDocker()
                if mismatch == 'id':
                    expected_id = 'different-container-id'
                else:
                    expected_id = 'container-id-good'
                    docker.resources[('container', 'seed-broker')]['Config']['Labels'][
                        'com.dataforge.run-id'] = 'different-run'
                result = restore.cleanup_resources(
                    RUN_ID, 'isolated-net', 'network-id-good',
                    {'seed-broker': expected_id}, [], runner=docker)
                self.assertFalse(result['cleanup_identity_ok'])
                self.assertEqual(result['containers_removed'], [])
                self.assertIn(('container', 'seed-broker'), docker.resources)
                self.assertFalse(any(len(call) > 2 and call[2] == 'rm' for call in docker.calls))

    def test_wrong_volume_or_network_labels_fail_closed(self):
        for resource_kind in ('volume', 'network'):
            with self.subTest(resource_kind=resource_kind):
                docker = FakeDocker()
                resource_name = 'seed-data' if resource_kind == 'volume' else 'isolated-net'
                docker.resources[(resource_kind, resource_name)]['Labels']['com.dataforge.run-id'] = 'other-run'
                result = restore.cleanup_resources(
                    RUN_ID, 'isolated-net', 'network-id-good', {}, ['seed-data'], runner=docker)
                self.assertFalse(result['cleanup_identity_ok'])
                self.assertFalse(any(len(call) > 2 and call[2] == 'rm' for call in docker.calls))
                self.assertIn((resource_kind, resource_name), docker.resources)

    def test_wrong_network_id_fails_closed_without_any_deletion(self):
        docker = FakeDocker()
        result = restore.cleanup_resources(
            RUN_ID, 'isolated-net', 'wrong-network-id',
            {'seed-broker': 'container-id-good'}, ['seed-data'], runner=docker)
        self.assertFalse(result['cleanup_identity_ok'])
        self.assertFalse(any(len(call) > 2 and call[2] == 'rm' for call in docker.calls))
        self.assertEqual(len(docker.resources), 3)

    def test_missing_identity_fields_fail_closed_without_any_deletion(self):
        cases = (
            ('container', 'seed-broker', 'Config', 'Labels', 'com.dataforge.run-id'),
            ('container', 'seed-broker', None, None, 'Id'),
            ('volume', 'seed-data', None, 'Labels', 'com.dataforge.rehearsal'),
            ('network', 'isolated-net', None, 'Labels', 'com.dataforge.run-id'),
            ('network', 'isolated-net', None, None, 'Id'),
        )
        for kind, name, section, subsection, field in cases:
            with self.subTest(kind=kind, field=field):
                docker = FakeDocker()
                resource = docker.resources[(kind, name)]
                parent = resource if section is None else resource[section]
                if subsection is not None:
                    parent = parent[subsection]
                del parent[field]
                result = restore.cleanup_resources(
                    RUN_ID, 'isolated-net', 'network-id-good',
                    {'seed-broker': 'container-id-good'}, ['seed-data'], runner=docker)
                self.assertFalse(result['cleanup_identity_ok'])
                self.assertEqual(len(docker.resources), 3)
                self.assertFalse(any(len(call) > 2 and call[2] == 'rm' for call in docker.calls))

    def test_network_without_isolation_options_fails_closed(self):
        docker = FakeDocker()
        docker.resources[('network', 'isolated-net')]['Options'][
            'com.docker.network.bridge.enable_ip_masquerade'] = 'true'
        result = restore.cleanup_resources(
            RUN_ID, 'isolated-net', 'network-id-good',
            {'seed-broker': 'container-id-good'}, ['seed-data'], runner=docker)
        self.assertFalse(result['cleanup_identity_ok'])
        self.assertEqual(len(docker.resources), 3)
        self.assertFalse(any(len(call) > 2 and call[2] == 'rm' for call in docker.calls))

    def test_missing_or_wrongly_named_resource_fails_closed_without_deletion(self):
        docker = FakeDocker()
        del docker.resources[('container', 'seed-broker')]
        result = restore.cleanup_resources(
            RUN_ID, 'isolated-net', 'network-id-good',
            {'seed-broker': 'container-id-good'}, [], runner=docker)
        self.assertFalse(result['cleanup_identity_ok'])
        self.assertEqual(result['containers_removed'], [])
        self.assertFalse(any(len(call) > 2 and call[2] == 'rm' for call in docker.calls))

        docker = FakeDocker()
        docker.resources[('container', 'seed-broker')]['Name'] = '/different-name'
        result = restore.cleanup_resources(
            RUN_ID, 'isolated-net', 'network-id-good',
            {'seed-broker': 'container-id-good'}, [], runner=docker)
        self.assertFalse(result['cleanup_identity_ok'])
        self.assertFalse(any(len(call) > 2 and call[2] == 'rm' for call in docker.calls))

    def test_same_name_in_another_resource_type_is_not_treated_as_container(self):
        docker = FakeDocker()
        docker.resources[('volume', 'seed-broker')] = {
            'Name': 'seed-broker', 'Driver': 'local',
            'Labels': {'com.dataforge.rehearsal': 'g03-synthetic', 'com.dataforge.run-id': RUN_ID},
        }
        del docker.resources[('container', 'seed-broker')]
        result = restore.cleanup_resources(
            RUN_ID, 'isolated-net', 'network-id-good',
            {'seed-broker': 'container-id-good'}, [], runner=docker)
        self.assertFalse(result['cleanup_identity_ok'])
        self.assertIn(('volume', 'seed-broker'), docker.resources)
        self.assertFalse(any(call[:3] == ['docker', 'container', 'rm'] for call in docker.calls))

    def test_startup_diagnostics_are_category_only(self):
        state = {'State': {'Running': True, 'OOMKilled': False, 'ExitCode': 0}}
        with patch.object(
                restore, 'run', return_value=subprocess.CompletedProcess(
                    ['docker', 'logs'], 0, 'ERROR: Invalid configuration; do-not-print-this', '')) as mocked:
            category = restore.startup_failure_category('synthetic-only', state)
        self.assertEqual(category, 'kafka_configuration')
        self.assertNotIn('do-not-print-this', category)
        mocked.assert_called_once_with(['docker', 'logs', '--tail', '80', 'synthetic-only'],
                                       timeout=3, check=False)

    def test_startup_diagnostics_distinguish_unready_internal_listener(self):
        state = {'State': {'Running': True, 'OOMKilled': False, 'ExitCode': 0}}
        with patch.object(restore, 'run', side_effect=[
                subprocess.CompletedProcess(['docker', 'logs'], 0, '', ''),
                subprocess.CompletedProcess(['docker', 'exec'], 1, '', '')]) as mocked:
            category = restore.startup_failure_category('synthetic-only', state)
        self.assertEqual(category, 'internal_listener_unready')
        self.assertEqual(mocked.call_count, 2)

    def test_startup_diagnostics_distinguish_unready_external_listener(self):
        state = {'State': {'Running': True, 'OOMKilled': False, 'ExitCode': 0}}
        with patch.object(restore, 'run', side_effect=[
                subprocess.CompletedProcess(['docker', 'logs'], 0, '', ''),
                subprocess.CompletedProcess(['docker', 'exec', 'internal'], 0, '', ''),
                subprocess.CompletedProcess(['docker', 'exec', 'external'], 1, '', '')]) as mocked:
            category = restore.startup_failure_category('synthetic-only', state)
        self.assertEqual(category, 'external_listener_unready')
        self.assertEqual(mocked.call_count, 3)

    def test_startup_diagnostics_bound_docker_exec_and_classify_timeout(self):
        state = {'State': {'Running': True, 'OOMKilled': False, 'ExitCode': 0}}
        with patch.object(restore, 'run', side_effect=[
                subprocess.CompletedProcess(['docker', 'logs'], 0, '', ''),
                subprocess.TimeoutExpired(['docker', 'exec'], 3)]) as mocked:
            category = restore.startup_failure_category('synthetic-only', state)
        self.assertEqual(category, 'internal_listener_docker_exec_timeout')
        self.assertEqual(mocked.call_count, 2)
        self.assertEqual(mocked.call_args.kwargs['timeout'], 3)


if __name__ == '__main__':
    unittest.main()
