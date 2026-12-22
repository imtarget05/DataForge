import io
import json
import unittest
from datetime import date
from email.message import Message
from unittest.mock import Mock, patch

from infra.forecast import server


class ForecastInferenceHandlerTests(unittest.TestCase):
    def make_handler(self, authorization_values):
        handler = object.__new__(server.Handler)
        handler.path = '/v1/predict'
        handler.headers = Message()
        for value in authorization_values:
            handler.headers.add_header('Authorization', value)
        handler.rfile = io.BytesIO(b'{"date":"2026-12-21","history":[1]}')
        handler.reply = Mock()
        return handler

    def test_duplicate_authorization_headers_are_denied_before_model_or_body_read(self):
        handler = self.make_handler(['Bearer synthetic-token', 'Bearer synthetic-token'])
        with patch.object(server, 'token', b'Bearer synthetic-token', create=True), \
                patch.object(server, 'model', {
                    'run_id': 'synthetic-run', 'model_version': 1,
                }, create=True):
            handler.do_POST()
        handler.reply.assert_called_once_with(401, {})
        self.assertEqual(handler.rfile.tell(), 0)

    def test_single_authorization_header_is_still_checked_exactly(self):
        handler = self.make_handler(['Bearer wrong-token'])
        with patch.object(server, 'token', b'Bearer synthetic-token', create=True), \
                patch.object(server, 'model', {
                    'run_id': 'synthetic-run', 'model_version': 1,
                }, create=True):
            handler.do_POST()
        handler.reply.assert_called_once_with(401, {})
        self.assertEqual(handler.rfile.tell(), 0)

    def test_single_valid_authorization_still_returns_versioned_prediction(self):
        handler = self.make_handler(['Bearer synthetic-token'])
        payload = {'date': '2026-12-21', 'history': list(range(14))}
        body = json.dumps(payload).encode()
        handler.headers.replace_header('Authorization', 'Bearer synthetic-token')
        handler.headers['Content-Length'] = str(len(body))
        handler.rfile = io.BytesIO(body)
        fixture = {
            'target': date(2026, 12, 21), 'next_day_index': 210,
            'weights': [1.0, 0.0, 1.0, 0.0], 'intercept': 0.0,
            'model_name': 'DataForgeDailyRevenue', 'model_version': 3,
            'feature_version': 'daily-revenue-lag-v1', 'run_id': 'synthetic-run',
        }
        with patch.object(server, 'token', b'Bearer synthetic-token', create=True), \
                patch.object(server, 'model', fixture, create=True):
            handler.do_POST()
        handler.reply.assert_called_once_with(200, {
            'model_name': 'DataForgeDailyRevenue', 'model_version': 3,
            'feature_version': 'daily-revenue-lag-v1', 'run_id': 'synthetic-run',
            'prediction_cents': 217, 'target_date': '2026-12-21',
        })


if __name__ == '__main__':
    unittest.main()
