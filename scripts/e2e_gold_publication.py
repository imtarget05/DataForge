"""Run only against an empty disposable PostgreSQL cluster on a temporary socket."""
import os
from pathlib import Path
import tempfile
import time
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
import shutil
import sys
import subprocess
import uuid
from urllib.parse import urlparse

import pandas as pd
import psycopg2

from data_exporters.export_cdc_revenue_mart import export_cdc_revenue_mart


def run_mage(dsn):
    root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(dir='/tmp') as home:
        project = Path(home) / 'gold_fixture'
        for name in ('metadata.yaml', 'pipelines/cdc_revenue_mart/metadata.yaml',
                     'data_loaders/load_canonical_cdc.py',
                     'transformers/deduplicate_cdc_booking_state.py',
                     'data_exporters/export_cdc_revenue_mart.py',
                     'gold_publication.py', 'scripts/check_gold_contract.sql'):
            dest = project / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(root / name, dest)
        env = dict(HOME=home, PATH=os.environ['PATH'], PYTHONPATH=str(project),
                   DATAFORGE_DATABASE_URL=dsn, MAGE_DISABLE_TRACKING='1',
                   DATAFORGE_REPLAY_START_DATE='2026-12-21',
                   DATAFORGE_REPLAY_END_DATE='2026-12-21')
        for mode, totals, manifests in (
            ('bounded', (1, 500), (4, 3)),
            ('full', (2, 1499), (5, 3)),
            ('delete', (1, 999), (6, 4)),
            ('delete_retry', (1, 999), (7, 5)),
        ):
            if mode == 'delete':
                with psycopg2.connect(dsn) as db, db.cursor() as cur:
                    cur.execute("""INSERT INTO canonical_booking_events VALUES
                        ('deleted','b','cancelled',500,'2026-12-24 01:00Z',true,0,4,now(),'EUR')""")
                env.update(DATAFORGE_REPLAY_START_DATE='2026-12-24', DATAFORGE_REPLAY_END_DATE='2026-12-24')
            if mode == 'full':
                del env['DATAFORGE_REPLAY_START_DATE'], env['DATAFORGE_REPLAY_END_DATE']
            result = subprocess.run([str(Path(sys.executable).with_name('mage')), 'run', '.',
                                     'cdc_revenue_mart', '--test'], cwd=project, env=env,
                                    capture_output=True, text=True, timeout=120)
            if result.returncode:
                raise RuntimeError((result.stdout + result.stderr)[-1600:])
            with psycopg2.connect(dsn) as db, db.cursor() as cur:
                cur.execute("""SELECT count(*),sum(revenue_cents) FROM cdc_gold_daily_revenue""")
                if cur.fetchone() != totals:
                    raise AssertionError('Mage totals mismatch')
                cur.execute("""SELECT count(*),count(replay_start) FROM cdc_gold_publications""")
                if cur.fetchone() != manifests:
                    raise AssertionError('Mage publication count mismatch')
            print('PASS Mage CLI', mode)


def competing_writer(dsn, index):
    from data_loaders.load_canonical_cdc import load_canonical_cdc
    from transformers.deduplicate_cdc_booking_state import deduplicate_cdc_booking_state
    day = '2026-12-23' if index % 2 else ''
    os.environ.update(DATAFORGE_DATABASE_URL=dsn, DATAFORGE_REPLAY_START_DATE=day,
                      DATAFORGE_REPLAY_END_DATE=day,
                      PGOPTIONS='-c lock_timeout=30000')
    frame = deduplicate_cdc_booking_state(load_canonical_cdc())
    if index == 1:
        frame.loc[frame.booking_id == 'outside', 'amount_cents'] = 1000
    try:
        export_cdc_revenue_mart(frame)
    except ValueError as exc:
        if index != 1 or str(exc) != 'gold_reconciliation_failed':
            raise
        return 'rollback'
    return 'commit'


def contention(dsn):
    with ProcessPoolExecutor(4, mp_context=multiprocessing.get_context('spawn')) as pool:
        with psycopg2.connect(dsn) as db, db.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext('dataforge.cdc_gold_daily_revenue'))")
            jobs = [pool.submit(competing_writer, dsn, i) for i in range(4)]
            deadline = time.monotonic() + 25
            while True:
                cur.execute("""SELECT count(DISTINCT pid) FROM pg_locks WHERE
                    locktype='advisory' AND NOT granted AND objid IN
                    (SELECT objid FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory')""")
                if cur.fetchone()[0] == 4:
                    break
                for job in jobs:
                    if job.done():
                        raise AssertionError(f'writer bypassed lock {job.result()}')
                if time.monotonic() > deadline:
                    raise AssertionError('four waiting writers not observed')
                time.sleep(.05)
        if [job.result(timeout=35) for job in jobs] != ['commit','rollback','commit','commit']:
            raise AssertionError('unexpected contention outcome')
    with psycopg2.connect(dsn) as db, db.cursor() as cur:
        cur.execute("""SELECT event_date::text,currency_code,revenue_cents,paid_bookings,
            source_events FROM cdc_gold_daily_revenue""")
        if cur.fetchall() != [('2026-12-23','USD',999,1,1)]:
            raise AssertionError('contention changed Gold')
        cur.execute("SELECT count(*),count(replay_start) FROM cdc_gold_publications")
        if cur.fetchone() != (10,6):
            raise AssertionError('incorrect manifest count after contention')
        cur.execute("SELECT booking_id,amount_cents FROM cdc_fact_booking_state")
        if cur.fetchall() != [('outside',999)]:
            raise AssertionError('contention changed facts')
    print('PASS 4 waiting PostgreSQL writers, 3 commits, 1 rollback, 999 USD cents')


def exercise(dsn):
    os.environ.update(DATAFORGE_DATABASE_URL=dsn, DATAFORGE_REPLAY_START_DATE='',
                      DATAFORGE_REPLAY_END_DATE='')
    with psycopg2.connect(dsn) as db, db.cursor() as cur:
        cur.execute("""CREATE TABLE canonical_booking_events AS SELECT 'a'::text event_id,
            'b'::text booking_id, 'paid'::text event_type, 100::bigint amount_cents,
            '2026-12-21 00:00Z'::timestamptz event_time, false is_deleted,
            0 source_partition, 1::bigint source_offset, now() updated_at, 'USD'::text currency_code""")
    frame = pd.DataFrame([dict(booking_id='b', event_date='2026-12-21', booking_status='paid',
                               amount_cents=100, currency_code='USD', source_events=1, is_deleted=False)])
    export_cdc_revenue_mart(frame)
    for bad in (frame.assign(amount_cents=101), frame.iloc[:0]):
        try:
            export_cdc_revenue_mart(bad)
        except ValueError as error:
            if str(error) != 'gold_reconciliation_failed':
                raise
        else:
            raise AssertionError('invalid publication succeeded')
    with psycopg2.connect(dsn) as db, db.cursor() as cur:
        cur.execute("ALTER TABLE canonical_booking_events ALTER COLUMN amount_cents TYPE numeric")
    try:
        export_cdc_revenue_mart(frame)
    except ValueError as error:
        if str(error) != 'gold_source_schema_mismatch':
            raise
    else:
        raise AssertionError('breaking source schema accepted')
    with psycopg2.connect(dsn) as db, db.cursor() as cur:
        cur.execute("""SELECT amount_cents,revenue_cents,contract_version,facts,grains,
            source_watermark IS NOT NULL FROM cdc_fact_booking_state
            CROSS JOIN cdc_gold_daily_revenue CROSS JOIN cdc_gold_publications""")
        if cur.fetchall() != [(100, 100, 'cdc-gold-v1', 1, 1, True)]:
            raise AssertionError('previous snapshot or manifest changed')
    with psycopg2.connect(dsn) as db, db.cursor() as cur:
        cur.execute("ALTER TABLE canonical_booking_events ALTER COLUMN amount_cents TYPE bigint")
        cur.execute("""INSERT INTO canonical_booking_events VALUES
            ('move','b','paid',500,'2026-12-22 01:00Z',false,0,2,now(),'EUR'),
            ('other','outside','paid',999,'2026-12-23 01:00Z',false,0,3,now(),'USD')""")
    os.environ.update(DATAFORGE_REPLAY_START_DATE='2026-12-21', DATAFORGE_REPLAY_END_DATE='2026-12-21')
    moved = frame.assign(event_date='2026-12-22', amount_cents=500, currency_code='EUR', source_events=2)
    for bad in (moved.iloc[:0], moved.assign(amount_cents=501), moved.assign(booking_id='outside')):
        try:
            export_cdc_revenue_mart(bad)
        except ValueError as error:
            if str(error) != 'gold_reconciliation_failed':
                raise
        else:
            raise AssertionError('bad window accepted')
    export_cdc_revenue_mart(moved)
    export_cdc_revenue_mart(moved)
    with psycopg2.connect(dsn) as db, db.cursor() as cur:
        cur.execute("SELECT event_date::text,currency_code,revenue_cents,source_events FROM cdc_gold_daily_revenue")
        if cur.fetchall() != [('2026-12-22','EUR',500,2)]:
            raise AssertionError('wrong replay totals')
        cur.execute("""SELECT replay_start::text,replay_end::text,first_day::text,last_day::text,
            facts,grains FROM cdc_gold_publications WHERE replay_start IS NOT NULL""")
        if cur.fetchall() != [('2026-12-21','2026-12-21','2026-12-22','2026-12-22',1,1)] * 2:
            raise AssertionError('wrong window manifest')
    if '--mage' in sys.argv:
        run_mage(dsn)
        contention(dsn)
    print('PASS bounded replay, missing/extra IDs, currency move, retry, window manifests')
    print('PASS full publication, amount drift and missing booking rollback, schema rejection, one manifest')


def validated_ci_database_url(environment):
    url = environment.get('DATAFORGE_E2E_GOLD_DATABASE_URL')
    if not url or environment.get('DATAFORGE_E2E_GOLD_ISOLATED') != '1':
        raise ValueError('gold_ci_database_not_explicitly_isolated')
    parsed = urlparse(url)
    if (parsed.scheme not in ('postgres', 'postgresql') or parsed.hostname != '127.0.0.1'
            or parsed.path != '/dataforge_gold_ci' or parsed.username != 'fixture'
            or parsed.port is None or parsed.query or parsed.fragment):
        raise ValueError('gold_ci_database_identity_invalid')
    return url


def run_ci_database(environment):
    base = validated_ci_database_url(environment)
    schema = 'gold_fixture_' + uuid.uuid4().hex
    with psycopg2.connect(base) as db, db.cursor() as cursor:
        cursor.execute('CREATE SCHEMA ' + schema)
    try:
        dsn = psycopg2.extensions.make_dsn(base, options='-csearch_path=' + schema)
        exercise(dsn)
    finally:
        with psycopg2.connect(base) as db, db.cursor() as cursor:
            cursor.execute('DROP SCHEMA ' + schema + ' CASCADE')


if __name__ == '__main__':
    if os.environ.get('DATAFORGE_E2E_GOLD_DATABASE_URL'):
        run_ci_database(os.environ)
    else:
        with tempfile.TemporaryDirectory(dir='/tmp') as directory:
            cluster = str(Path(directory) / 'pg')
            subprocess.run(['initdb', '-D', cluster, '-A', 'trust', '-U', 'fixture', '--no-locale'],
                           check=True, stdout=subprocess.DEVNULL)
            ctl = ['pg_ctl', '-D', cluster, '-w']
            subprocess.run(ctl + ['-l', directory + '/server.log', '-o',
                                  f"-h '' -k {directory}", 'start'], check=True)
            try:
                exercise(f'host={directory} dbname=postgres user=fixture port=5432')
            finally:
                subprocess.run(ctl + ['stop'], check=True)
