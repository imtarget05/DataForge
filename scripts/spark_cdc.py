"""Spark batch and available-now stream for an isolated booking CDC warehouse."""
import os
import sys
import zipfile
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import psycopg2
from scripts.cdc_consumer import _deserialize_json, persist


def _local_kafka_connector_jar() -> Path:
    configured = os.environ.get('SPARK_KAFKA_CONNECTOR_JAR', '')
    jar = Path(configured).expanduser() if configured else None
    if (jar is None or not jar.is_file() or jar.suffix.lower() != '.jar' or
            not zipfile.is_zipfile(jar)):
        raise RuntimeError('spark_kafka_connector_jar_not_available_locally')
    return jar.resolve()


def session():
    connector_jar = _local_kafka_connector_jar()
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        raise RuntimeError('pyspark_not_available_locally') from None
    os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
    return (SparkSession.builder.master('local[2]').appName('DataForgeCDC')
            .config('spark.ui.enabled', 'false')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.jars', str(connector_jar))
            .getOrCreate())


def run(spark, broker, topic, dsn, checkpoint=None):
    reader = spark.readStream if checkpoint else spark.read
    reader = (reader.format('kafka').option('kafka.bootstrap.servers', broker)
              .option('subscribe', topic).option('startingOffsets', 'earliest')
              .option('failOnDataLoss', 'true'))
    if checkpoint:
        reader = reader.option('maxOffsetsPerTrigger', 5000)
    frame = reader.load().select('topic', 'partition', 'offset', 'key', 'value')

    def merge(batch, batch_id):
        # Persist commits each source coordinate. Replays after a partial batch
        # are deduplicated by the same raw ledger as the standalone consumer.
        ordered = batch.repartition('partition').sortWithinPartitions('partition', 'offset')
        with closing(psycopg2.connect(dsn)) as db:
            for row in ordered.toLocalIterator():
                persist(db, SimpleNamespace(topic=row.topic, partition=row.partition,
                        offset=row.offset, key=_deserialize_json(row.key),
                        value=_deserialize_json(row.value)))
            with db, db.cursor() as cursor:
                cursor.execute("""CREATE TABLE IF NOT EXISTS spark_cdc_runs (
                    topic text, batch_id bigint, completed_at timestamptz default now())""")
                cursor.execute('INSERT INTO spark_cdc_runs(topic,batch_id) VALUES (%s,%s)',
                               (topic, batch_id))

    if checkpoint:
        query = (frame.writeStream.foreachBatch(merge).trigger(availableNow=True)
                 .option('checkpointLocation', str(checkpoint)).start())
        query.awaitTermination()
    else:
        merge(frame, None)


if __name__ == '__main__':
    spark = session()
    try:
        run(spark, os.environ['SPARK_KAFKA_BOOTSTRAP'], os.environ['SPARK_CDC_TOPIC'],
            os.environ['SPARK_WAREHOUSE_DSN'], os.getenv('SPARK_CHECKPOINT'))
    finally:
        spark.stop()
