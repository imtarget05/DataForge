"""Fail-closed identity checks for the hosted Gold publication fixture."""
import uuid
from urllib.parse import urlparse


def validated_ci_database_url(environment):
    """Accept only the declared loopback PostgreSQL fixture identity."""
    url = environment.get('DATAFORGE_E2E_GOLD_DATABASE_URL')
    if not url or environment.get('DATAFORGE_E2E_GOLD_ISOLATED') != '1':
        raise ValueError('gold_ci_database_not_explicitly_isolated')
    parsed = urlparse(url)
    if (parsed.scheme not in ('postgres', 'postgresql') or
            parsed.hostname != '127.0.0.1' or parsed.port != 5432 or
            parsed.path != '/dataforge_gold_ci' or parsed.username != 'fixture' or
            parsed.password != 'synthetic-ci-only' or parsed.query or parsed.fragment):
        raise ValueError('gold_ci_database_identity_invalid')
    return url


def run_ci_database(environment, postgres, exercise):
    """Run against one owned schema and always drop only that schema."""
    base = validated_ci_database_url(environment)
    schema = 'gold_fixture_' + uuid.uuid4().hex
    with postgres.connect(base) as database, database.cursor() as cursor:
        cursor.execute('CREATE SCHEMA ' + schema)
    try:
        dsn = postgres.extensions.make_dsn(base, options='-csearch_path=' + schema)
        exercise(dsn)
    finally:
        with postgres.connect(base) as database, database.cursor() as cursor:
            cursor.execute('DROP SCHEMA ' + schema + ' CASCADE')
