"""The public entry point cannot invoke private mutation or model routes."""
from __future__ import annotations

import unittest
from unittest.mock import patch

import public_analytics_server as public


class PublicAnalyticsServerTest(unittest.TestCase):
    def test_denies_private_routes_before_the_application_runs(self) -> None:
        for method, path in [
            ('POST', '/v1/replays'), ('POST', '/v1/pipeline-runs'),
            ('POST', '/v1/predict'), ('POST', '/v1/risk/score'),
            ('GET', '/v1/models/drift'), ('GET', '/readyz/model'),
            ('POST', '/v1/analytics/revenue'),
        ]:
            with self.subTest(method=method, path=path), \
                 patch.object(public, 'analytics_application') as private:
                responses = []
                body = b''.join(public.application(
                    {'REQUEST_METHOD': method, 'PATH_INFO': path},
                    lambda status, headers: responses.append((status, headers)),
                ))
                self.assertEqual(responses[0][0], '404 Not Found')
                self.assertEqual(body, b'{"error":"not_found"}')
                private.assert_not_called()

    def test_delegates_only_declared_read_paths(self) -> None:
        with patch.object(public, 'analytics_application', return_value=[b'ok']) as private:
            for path in public.PUBLIC_GET_PATHS:
                response = public.application({'REQUEST_METHOD': 'GET', 'PATH_INFO': path},
                                              lambda *_: None)
                self.assertEqual(response, [b'ok'])
                self.assertEqual(private.call_args.args[0]['PATH_INFO'], path)


if __name__ == '__main__':
    unittest.main()
