"""Fail-closed identity checks for the hosted Gold publication fixture."""
import unittest

from scripts.gold_ci_isolation import validated_ci_database_url


class GoldCiIsolationTests(unittest.TestCase):
    def test_only_explicit_loopback_fixture_database_is_accepted(self):
        url = 'postgresql://fixture:synthetic-ci-only@127.0.0.1:5432/dataforge_gold_ci'
        self.assertEqual(validated_ci_database_url({
            'DATAFORGE_E2E_GOLD_DATABASE_URL': url,
            'DATAFORGE_E2E_GOLD_ISOLATED': '1',
        }), url)
        for environment in (
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('127.0.0.1', 'db.internal'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('dataforge_gold_ci', 'warehouse'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('fixture:', 'admin:'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('postgresql://', 'mysql://'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace('synthetic-ci-only', 'other-password'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url.replace(':5432/', ':5433/'),
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url + '?sslmode=disable',
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
            {'DATAFORGE_E2E_GOLD_DATABASE_URL': url + '#untrusted',
             'DATAFORGE_E2E_GOLD_ISOLATED': '1'},
        ):
            with self.subTest(environment=environment):
                with self.assertRaises(ValueError):
                    validated_ci_database_url(environment)


if __name__ == '__main__':
    unittest.main()
