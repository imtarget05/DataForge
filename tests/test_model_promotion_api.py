import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from analytics_server import _promotion_candidate_for_run, application
from retraining import PromotionCommitError


class ModelPromotionApiTests(unittest.TestCase):
    @staticmethod
    def call(body, token='synthetic-admin-token'):
        raw = json.dumps(body).encode()
        statuses = []

        def start_response(status, _headers):
            statuses.append(status)

        environ = {
            'REQUEST_METHOD': 'POST',
            'PATH_INFO': '/v1/models/DataForgeDailyRevenue/promote',
            'QUERY_STRING': '',
            'CONTENT_LENGTH': str(len(raw)),
            'wsgi.input': io.BytesIO(raw),
            'HTTP_AUTHORIZATION': f'Bearer {token}' if token else '',
        }
        body = b''.join(application(environ, start_response))
        return statuses[-1], json.loads(body)

    @staticmethod
    def candidate_file(artifacts):
        directory = artifacts / 'candidates'
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / 'candidate-run-1.json'
        raw = json.dumps({
            'model_name': 'DataForgeDailyRevenue', 'model_version': 9,
            'run_id': 'candidate-run-1', 'promotion_status': 'pending_approval',
            'candidate_path': str(path.resolve()),
        }, sort_keys=True).encode()
        path.write_bytes(raw)
        report_ref = f'sha256:{hashlib.sha256(raw).hexdigest()}'
        return path, report_ref

    def test_promotion_requires_dedicated_admin_token_before_candidate_lookup(self):
        with patch.dict('os.environ', {'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only',
                                       'DATAFORGE_MODEL_ADMIN_IDENTITY': 'operator@example.test'}), \
                patch('analytics_server._promotion_candidate_for_run') as lookup:
            status, body = self.call({'run_id': 'candidate-run-1',
                                      'expected_current_alias': '8',
                                      'acceptance_report_ref': 'sha256:' + 'a' * 64})
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(body, {'error': 'unauthorized'})
        lookup.assert_not_called()

    def test_reviewer_token_mapping_binds_server_identity_and_disables_admin_fallback(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            _candidate, report_ref = self.candidate_file(artifacts)
            body = {'run_id': 'candidate-run-1', 'expected_current_alias': '8',
                    'acceptance_report_ref': report_ref}
            settings = {
                'DATAFORGE_ARTIFACTS_DIR': str(artifacts),
                'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only-token-123',
                'DATAFORGE_MODEL_ADMIN_IDENTITY': 'shared-operator',
                'DATAFORGE_MODEL_REVIEWER_TOKENS': json.dumps({
                    'reviewer-a@example.test': 'reviewer-secret-12345',
                    'reviewer-b@example.test': 'reviewer-secret-67890'}),
            }
            with patch.dict('os.environ', settings, clear=True), \
                    patch('retraining.promote_candidate', return_value={
                        'status': 'promoted', 'candidate_version': 9}) as promote:
                status, result = self.call(body, token='admin-only-token-123')
                self.assertEqual((status, result),
                                 ('401 Unauthorized', {'error': 'unauthorized'}))
                promote.assert_not_called()
                status, result = self.call(body, token='reviewer-secret-67890')
                self.assertEqual(status, '200 OK')
                self.assertEqual(result['status'], 'promoted')
                self.assertEqual(promote.call_args.args[1], 'reviewer-b@example.test')

    def test_invalid_reviewer_mapping_fails_closed(self):
        body = {'run_id': 'candidate-run-1', 'expected_current_alias': '8',
                'acceptance_report_ref': 'sha256:' + 'a' * 64}
        for mapping in ('not-json', '{}', json.dumps({'a': 'same-token-12345678',
                                                     'b': 'same-token-12345678'})):
            with self.subTest(mapping=mapping), patch.dict('os.environ', {
                    'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only-token-123',
                    'DATAFORGE_MODEL_REVIEWER_TOKENS': mapping}, clear=True), \
                    patch('analytics_server._promotion_candidate_for_run') as lookup:
                status, result = self.call(body, token='admin-only-token-123')
                self.assertEqual((status, result),
                                 ('401 Unauthorized', {'error': 'unauthorized'}))
                lookup.assert_not_called()

    def test_analytics_token_cannot_replace_missing_or_equal_admin_token(self):
        body = {'run_id': 'candidate-run-1', 'expected_current_alias': '8',
                'acceptance_report_ref': 'sha256:' + 'a' * 64}
        with patch('analytics_server.TOKEN', 'analytics-only'), \
                patch.dict('os.environ', {'DATAFORGE_MODEL_ADMIN_IDENTITY':
                                          'operator@example.test'}, clear=True), \
                patch('analytics_server._promotion_candidate_for_run') as lookup:
            status, result = self.call(body, token='analytics-only')
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(result, {'error': 'unauthorized'})
        lookup.assert_not_called()
        with patch('analytics_server.TOKEN', 'analytics-only'), \
                patch.dict('os.environ', {
                    'DATAFORGE_MODEL_ADMIN_TOKEN': 'analytics-only',
                    'DATAFORGE_MODEL_ADMIN_IDENTITY': 'operator@example.test'}), \
                patch('analytics_server._promotion_candidate_for_run') as lookup:
            status, result = self.call(body, token='analytics-only')
        self.assertEqual(status, '401 Unauthorized')
        self.assertEqual(result, {'error': 'unauthorized'})
        lookup.assert_not_called()

    def test_missing_server_configured_approver_fails_closed(self):
        with patch.dict('os.environ', {'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only'}, clear=True):
            status, body = self.call({'run_id': 'candidate-run-1',
                                      'expected_current_alias': '8',
                                      'acceptance_report_ref': 'sha256:' + 'a' * 64},
                                     token='admin-only')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(body, {'error': 'promotion_unavailable'})

    def test_authenticated_promotion_binds_run_alias_and_report_digest(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            _candidate, report_ref = self.candidate_file(artifacts)
            body = {'run_id': 'candidate-run-1', 'expected_current_alias': '8',
                    'acceptance_report_ref': report_ref}
            with patch.dict('os.environ', {
                    'DATAFORGE_ARTIFACTS_DIR': str(artifacts),
                    'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only',
                    'DATAFORGE_MODEL_ADMIN_IDENTITY': 'operator@example.test'}), \
                    patch('retraining.promote_candidate', return_value={
                        'status': 'promoted', 'candidate_version': 9}) as promote:
                status, result = self.call(body, token='admin-only')
        self.assertEqual(status, '200 OK')
        self.assertEqual(result['status'], 'promoted')
        self.assertEqual(promote.call_args.args[1], 'operator@example.test')
        self.assertEqual(promote.call_args.kwargs, {
            'expected_current_alias': '8', 'acceptance_report_ref': report_ref})
        self.assertEqual(promote.call_args.args[0].name, 'candidate-run-1.json')

    def test_report_digest_mismatch_and_alias_conflict_do_not_report_success(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            _candidate, report_ref = self.candidate_file(artifacts)
            body = {'run_id': 'candidate-run-1', 'expected_current_alias': '8',
                    'acceptance_report_ref': 'sha256:' + '0' * 64}
            with patch.dict('os.environ', {
                    'DATAFORGE_ARTIFACTS_DIR': str(artifacts),
                    'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only',
                    'DATAFORGE_MODEL_ADMIN_IDENTITY': 'operator@example.test'}), \
                    patch('retraining.promote_candidate') as promote:
                status, result = self.call(body, token='admin-only')
            self.assertEqual(status, '409 Conflict')
            self.assertEqual(result, {'error': 'acceptance_report_mismatch'})
            promote.assert_not_called()

            body['acceptance_report_ref'] = report_ref
            with patch.dict('os.environ', {
                    'DATAFORGE_ARTIFACTS_DIR': str(artifacts),
                    'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only',
                    'DATAFORGE_MODEL_ADMIN_IDENTITY': 'operator@example.test'}), \
                    patch('retraining.promote_candidate', return_value={
                        'status': 'alias_revision_conflict', 'current_alias': '10'}):
                status, result = self.call(body, token='admin-only')
        self.assertEqual(status, '409 Conflict')
        self.assertEqual(result['status'], 'alias_revision_conflict')

    def test_unknown_registry_compensation_is_returned_as_unknown_not_success(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            _candidate, report_ref = self.candidate_file(artifacts)
            body = {'run_id': 'candidate-run-1', 'expected_current_alias': '8',
                    'acceptance_report_ref': report_ref}
            with patch.dict('os.environ', {
                    'DATAFORGE_ARTIFACTS_DIR': str(artifacts),
                    'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only',
                    'DATAFORGE_MODEL_ADMIN_IDENTITY': 'operator@example.test'}), \
                    patch('retraining.promote_candidate', side_effect=
                          PromotionCommitError('unknown', ['alias_restore_failed'])):
                status, result = self.call(body, token='admin-only')
        self.assertEqual(status, '503 Service Unavailable')
        self.assertEqual(result['status'], 'unknown')
        self.assertEqual(result['compensation_failures'], ['alias_restore_failed'])

    def test_candidate_lookup_rejects_escaped_or_ambiguous_candidate_files(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary)
            directory = artifacts / 'candidates'
            directory.mkdir()
            outside = artifacts / 'outside.json'
            outside.write_text(json.dumps({'model_name': 'DataForgeDailyRevenue',
                                           'run_id': 'candidate-run-1',
                                           'promotion_status': 'pending_approval'}))
            (directory / 'candidate-run-1.json').symlink_to(outside)
            self.assertIsNone(_promotion_candidate_for_run(
                'DataForgeDailyRevenue', 'candidate-run-1'))

            (directory / 'candidate-run-1.json').unlink()
            for name in ('one.json', 'two.json'):
                (directory / name).write_text(json.dumps({
                    'model_name': 'DataForgeDailyRevenue', 'run_id': 'candidate-run-1',
                    'promotion_status': 'pending_approval'}))
            self.assertIsNone(_promotion_candidate_for_run(
                'DataForgeDailyRevenue', 'candidate-run-1'))

    def test_invalid_request_shape_is_rejected(self):
        with patch.dict('os.environ', {'DATAFORGE_MODEL_ADMIN_TOKEN': 'admin-only',
                                       'DATAFORGE_MODEL_ADMIN_IDENTITY': 'operator@example.test'}):
            status, body = self.call({'run_id': '../candidate', 'expected_current_alias': '8',
                                      'acceptance_report_ref': 'sha256:' + 'a' * 64},
                                     token='admin-only')
        self.assertEqual(status, '422 Unprocessable Entity')
        self.assertEqual(body, {'error': 'invalid_promotion_request'})


if __name__ == '__main__':
    unittest.main()
