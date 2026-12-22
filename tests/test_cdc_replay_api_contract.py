"""In-process contracts for bounded CDC replay E2E evidence."""
import unittest
from unittest.mock import MagicMock, patch

from sqlglot import parse_one

from scripts.e2e_cdc_replay_api import snapshot, validated_synthetic_database_url


class CdcReplayApiContractTests(unittest.TestCase):
    def test_replay_target_requires_explicit_synthetic_isolation(self):
        valid = {
            'DATAFORGE_DATABASE_URL': 'synthetic-warehouse',
            'DATAFORGE_E2E_SYNTHETIC_DATABASE_URL': 'synthetic-warehouse',
            'DATAFORGE_SOURCE_DATABASE_URL': 'separate-source',
        }
        with patch('scripts.e2e_cdc_replay_api.DATABASE_URL', 'synthetic-warehouse'):
            self.assertEqual(validated_synthetic_database_url(valid), 'synthetic-warehouse')
            for environment, error in (
                ({}, 'explicitly designated synthetic'),
                ({**valid, 'DATAFORGE_DATABASE_URL': 'other'},
                 'explicitly designated synthetic'),
                ({key: value for key, value in valid.items()
                  if key != 'DATAFORGE_SOURCE_DATABASE_URL'},
                 'separate DATAFORGE_SOURCE_DATABASE_URL'),
                ({**valid, 'DATAFORGE_SOURCE_DATABASE_URL': 'synthetic-warehouse'},
                 'separate DATAFORGE_SOURCE_DATABASE_URL'),
            ):
                with self.subTest(environment=environment), self.assertRaisesRegex(SystemExit, error):
                    validated_synthetic_database_url(environment)
        with patch('scripts.e2e_cdc_replay_api.DATABASE_URL', 'different-database'), \
                self.assertRaisesRegex(SystemExit, 'must match the synthetic E2E database'):
            validated_synthetic_database_url(valid)

    def test_snapshot_fingerprints_facts_and_gold_without_returning_rows(self):
        connection = MagicMock()
        cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [(35, 'fact-hash'), (4, 'gold-hash')]
        with patch('scripts.e2e_cdc_replay_api.psycopg2.connect',
                   return_value=connection) as connect:
            result = snapshot('synthetic-database-url')

        connect.assert_called_once_with('synthetic-database-url')
        self.assertEqual(result, {
            'facts': (35, 'fact-hash'),
            'gold': (4, 'gold-hash'),
        })
        statements = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertEqual(len(statements), 2)
        self.assertIn('FROM cdc_fact_booking_state', statements[0])
        self.assertIn('FROM cdc_gold_daily_revenue', statements[1])
        self.assertIn('md5(COALESCE(string_agg(', statements[0])
        self.assertIn('md5(COALESCE(string_agg(', statements[1])
        self.assertIsNotNone(parse_one(statements[0], read='postgres'))
        self.assertIsNotNone(parse_one(statements[1], read='postgres'))
        self.assertNotIn('booking_id', str(result))


if __name__ == '__main__':
    unittest.main()
