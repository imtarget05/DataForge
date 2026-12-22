import io
import json
import unittest
from unittest.mock import patch

from analytics_server import application


def post_prediction(payload):
    body = json.dumps(payload, allow_nan=True).encode()
    environ = {
        'REQUEST_METHOD': 'POST',
        'PATH_INFO': '/v1/predict',
        'HTTP_AUTHORIZATION': 'Bearer forecast-test-token',
        'CONTENT_LENGTH': str(len(body)),
        'wsgi.input': io.BytesIO(body),
    }
    statuses = []
    with patch('analytics_server.TOKEN', 'forecast-test-token'):
        response = b''.join(application(environ, lambda status, _headers: statuses.append(status)))
    return statuses[-1], response


class ForecastRequestValidationTests(unittest.TestCase):
    def test_unknown_currency_field_is_rejected_before_model_access(self):
        status, body = post_prediction({
            'date': '2026-12-22', 'history': [100] * 14, 'currency_code': 'EUR',
        })
        self.assertEqual(status, '422 Unprocessable Entity')
        self.assertEqual(json.loads(body), {'error': 'invalid_prediction_request'})

    def test_non_finite_history_is_rejected_before_model_access(self):
        for value in (float('nan'), float('inf'), float('-inf')):
            with self.subTest(value=value):
                status, body = post_prediction({'date': '2026-12-22',
                                                'history': [100] * 13 + [value]})
                self.assertEqual(status, '422 Unprocessable Entity')
                self.assertEqual(json.loads(body), {'error': 'invalid_prediction_request'})

    def test_noncanonical_date_and_boolean_history_are_rejected(self):
        requests = [
            {'date': '2026-W52-2', 'history': [100] * 14},
            {'date': '2026-12-22', 'history': [100] * 13 + [True]},
        ]
        for payload in requests:
            with self.subTest(payload=payload):
                status, _body = post_prediction(payload)
                self.assertEqual(status, '422 Unprocessable Entity')


if __name__ == '__main__':
    unittest.main()
