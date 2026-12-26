"""Isolated render smoke for the DataForge dashboard HTML shell."""
import io
import unittest

from analytics_server import application


class DashboardShellTests(unittest.TestCase):
    def test_root_renders_dashboard_without_db_or_network(self):
        responses = []

        def start_response(status, headers):
            responses.append((status, dict(headers)))

        environ = {
            'PATH_INFO': '/',
            'REQUEST_METHOD': 'GET',
            'QUERY_STRING': '',
            'wsgi.input': io.BytesIO(b''),
            'CONTENT_LENGTH': '0',
        }
        body = b''.join(application(environ, start_response)).decode('utf-8')

        self.assertEqual(responses[0][0], '200 OK')
        self.assertTrue(responses[0][1]['Content-Type'].startswith('text/html'))
        for text in ('Revenue & data quality', 'Daily revenue trend',
                     'Revenue holdout WAPE', 'Actual vs forecast · holdout',
                     'Portfolio marts', 'portfolio-dataset',
                     'Rejected / quarantined', 'Quality rejects',
                     'Kafka backlog', 'Access token',
                     "query.set('limit','100')", 'pageQuery.set(\'cursor\',cursor)',
                     'pages>1000'):
            self.assertIn(text, body)


if __name__ == '__main__':
    unittest.main()
