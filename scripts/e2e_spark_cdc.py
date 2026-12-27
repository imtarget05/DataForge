"""Isolated local Kafka and PostgreSQL parity drill."""
import json
import os
import subprocess
import sys
import tempfile
import uuid
from contextlib import closing
from pathlib import Path

import psycopg2
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from scripts.cdc_consumer import ensure_quarantine_schema
from scripts.e2e_gold_fastapi import setting
from scripts.spark_cdc import run, session

BROKER = '127.0.0.1:29092'


def child_env(**updates):
    env = dict(os.environ, **updates)
    root = str(Path(__file__).resolve().parent.parent)
    paths = [part for part in env.get('PYTHONPATH', '').split(os.pathsep) if part]
    if root not in paths:
        paths.append(root)
    env['PYTHONPATH'] = os.pathsep.join(paths)
    return env


def interrupt_after_commit():
    from scripts import spark_cdc
    spark = session()
    gateway = spark.sparkContext._gateway.proc
    if gateway is None or gateway.poll() is not None:
        raise RuntimeError('no private Spark JVM')
    persist = spark_cdc.persist

    from threading import Event
    injected = Event()

    def interrupt(db, record):
        persist(db, record)
        if record.offset == 10000:
            injected.set()
            gateway.kill()
            raise RuntimeError("stop buffered iterator after JVM exit")


    spark_cdc.persist = interrupt
    try:
        run(spark, BROKER, os.environ['SPARK_CDC_TOPIC'],
            os.environ['SPARK_WAREHOUSE_DSN'], os.environ['SPARK_CHECKPOINT'])
    except Exception:
        if injected.is_set() and gateway.wait(timeout=10) == -9:
            os._exit(73)
        raise
    raise RuntimeError('fault injection missed')


def gold(dsn, expected):
    from scripts.e2e_cdc_mart import mart_snapshot
    env = child_env(DATAFORGE_DATABASE_URL=dsn)
    for key in ('DATAFORGE_REPLAY_START_DATE', 'DATAFORGE_REPLAY_END_DATE'):
        env.pop(key, None)
    subprocess.run([str(Path(sys.executable).with_name('mage')), 'run', '.',
                    'cdc_revenue_mart', '--test'], env=env, check=True, timeout=300)
    with closing(psycopg2.connect(dsn)) as db, db.cursor() as c:
        c.execute("""SELECT event_date::text,currency_code,paid_bookings,revenue_cents
                     FROM cdc_gold_daily_revenue ORDER BY 1,2""")
        actual = c.fetchall()
        assert actual == expected, actual
        return mart_snapshot(c)


def main(tmp):
    topic = 'spark_' + uuid.uuid4().hex
    base = psycopg2.extensions.make_dsn(host='127.0.0.1', port=55433,
        user=setting('POSTGRES_USER'), password=setting('POSTGRES_PASSWORD'),
        dbname='dataforge_warehouse')
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    schemas = []
    spark = session()
    created = False
    try:
        admin.create_topics([NewTopic(topic, 1, 1)])
        created = True
        for suffix in ('batch', 'stream'):
            schema = topic + suffix
            with closing(psycopg2.connect(base)) as db, db, db.cursor() as c:
                c.execute('CREATE SCHEMA ' + schema)
                for table in ('raw_cdc_events', 'canonical_booking_events'):
                    c.execute(f'CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING ALL)')
            schemas.append(schema)
        batch, stream = [psycopg2.extensions.make_dsn(base, options='-csearch_path='+s)
                         for s in schemas]
        for dsn in (batch, stream):
            with closing(psycopg2.connect(dsn)) as db:
                ensure_quarantine_schema(db)
        checkpoint = Path(tmp)/'checkpoint'
        with closing(KafkaProducer(bootstrap_servers=BROKER, acks='all')) as producer:
            def emit(i, op='c', amount=100, day='02'):
                entity = dict(event_id=str(i), booking_id='b'+str(i), event_type='paid',
                              amount_cents=amount, event_time=f'2026-01-{day}T00:00:00Z')
                data = {'op': op, 'before' if op == 'd' else 'after': entity}
                producer.send(topic, key=json.dumps({'event_id':str(i)}).encode(),
                              value=json.dumps(data).encode())
            for i in range(10000):
                emit(i)
            producer.flush()
            run(spark, BROKER, topic, stream, checkpoint)
            gold(stream, [('2026-01-02','USD',10000,1000000)])
            print('stream initial Gold complete', flush=True)
            emit(0, 'u', 350, '01')
            emit(1, 'd')
            emit(2)
            producer.send(topic, value=b'broken')
            producer.flush()
        env = child_env(SPARK_CDC_TOPIC=topic, SPARK_WAREHOUSE_DSN=stream,
                        SPARK_CHECKPOINT=str(checkpoint))
        for key in ('PYSPARK_GATEWAY_PORT', 'PYSPARK_GATEWAY_SECRET'):
            env.pop(key, None)
        fault = subprocess.run([sys.executable, '-c',
            'from scripts.e2e_spark_cdc import interrupt_after_commit; interrupt_after_commit()'],
            env=env, timeout=180)
        assert fault.returncode == 73, fault.returncode
        assert not (checkpoint / 'commits' / '2').exists()
        with closing(psycopg2.connect(stream)) as db, db.cursor() as c:
            c.execute('SELECT count(*) FROM raw_cdc_events')
            assert c.fetchone() == (10001,)
        print('JVM interrupted after offset 10000 before checkpoint commit', flush=True)
        run(spark, BROKER, topic, stream, checkpoint)
        subprocess.run([str(Path(sys.executable).with_name('mage')), 'run', '.',
                        'spark_cdc_batch', '--test'], check=True,
                       env=child_env(SPARK_KAFKA_BOOTSTRAP=BROKER,
                                     SPARK_CDC_TOPIC=topic, SPARK_WAREHOUSE_DSN=batch))
        for dsn in (batch, stream):
            with closing(psycopg2.connect(dsn)) as db, db.cursor() as c:
                c.execute('SELECT count(*) FROM raw_cdc_events')
                assert c.fetchone() == (10004,)
                c.execute('SELECT count(*) FROM cdc_quarantine_events')
                assert c.fetchone() == (1,)
                c.execute("""SELECT (event_time AT TIME ZONE 'UTC')::date::text,
                          count(*),sum(amount_cents) FROM canonical_booking_events
                          WHERE NOT is_deleted GROUP BY 1 ORDER BY 1""")
                assert c.fetchall() == [('2026-01-01',1,350),('2026-01-02',9998,999800)]
                c.execute('SELECT batch_id FROM spark_cdc_runs ORDER BY batch_id')
                ids = c.fetchall()
                assert ids == ([(None,)] if dsn == batch else [(0,), (1,), (2,)]), ids
                print(ids, flush=True)
        expected = [('2026-01-01','USD',1,350),('2026-01-02','USD',9998,999800)]
        snapshot = gold(stream, expected)
        assert snapshot == gold(batch, expected) == gold(stream, expected)
        print('Gold replay and batch parity', snapshot)
        print('PASS: batch and resumed stream matched reference totals')
    finally:
        spark.stop()
        if created:
            admin.delete_topics([topic])
        admin.close()
        with closing(psycopg2.connect(base)) as db, db, db.cursor() as c:
            for schema in schemas:
                c.execute('DROP SCHEMA '+schema+' CASCADE')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as tmp:
        main(tmp)
