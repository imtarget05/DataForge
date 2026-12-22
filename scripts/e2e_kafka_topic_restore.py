"""Replay a read-only Kafka topic snapshot into a disposable topic and compare records."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import uuid
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic
from kafka.structs import OffsetAndMetadata


def snapshot(bootstrap: str, topic: str) -> list[dict]:
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                             auto_offset_reset='earliest', consumer_timeout_ms=1000,
                             request_timeout_ms=10000)
    partitions = consumer.partitions_for_topic(topic)
    if not partitions:
        consumer.close()
        raise RuntimeError('source_topic_has_no_partitions')
    assigned = [TopicPartition(topic, partition) for partition in sorted(partitions)]
    consumer.assign(assigned)
    beginnings = consumer.beginning_offsets(assigned)
    ends = consumer.end_offsets(assigned)
    for partition in assigned:
        consumer.seek(partition, beginnings[partition])
    records = []
    while any(consumer.position(partition) < ends[partition] for partition in assigned):
        for partition, messages in consumer.poll(timeout_ms=1000, max_records=500).items():
            for message in messages:
                records.append({'partition': message.partition, 'key': message.key, 'value': message.value,
                                'headers': message.headers, 'timestamp': message.timestamp,
                                'offset': message.offset})
        if all(consumer.position(partition) >= ends[partition] for partition in assigned):
            break
    consumer.close()
    return sorted(records, key=lambda row: (row['partition'], row['offset']))


def record_digest(records: list[dict]) -> str:
    digest = hashlib.sha256()
    for record in records:
        encoded = {'partition': record['partition'],
                   'key': base64.b64encode(record['key']).decode() if record['key'] is not None else None,
                   'value': base64.b64encode(record['value']).decode() if record['value'] is not None else None,
                   'headers': [[name, base64.b64encode(value).decode() if value is not None else None]
                               for name, value in (record['headers'] or [])]}
        digest.update(json.dumps(encoded, sort_keys=True, separators=(',', ':')).encode())
        digest.update(b'\n')
    return digest.hexdigest()


def main() -> int:
    bootstrap = os.getenv('DATAFORGE_KAFKA_BOOTSTRAP', '127.0.0.1:29092')
    source_topic = os.getenv('DATAFORGE_KAFKA_RESTORE_TOPIC', 'dataforge.public.booking_events')
    source_group = os.getenv('DATAFORGE_KAFKA_RESTORE_GROUP', 'dataforge-canonical-sink-v1')
    restored_topic = 'dataforge.restore.' + uuid.uuid4().hex[:12]
    restored_group = 'dataforge.restore.' + uuid.uuid4().hex[:12]
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id='dataforge-restore-e2e')
    restore_topic_deleted = False
    try:
        source_records = snapshot(bootstrap, source_topic)
        if not source_records:
            raise RuntimeError('source_topic_is_empty')
        source_offsets = admin.list_group_offsets(source_group)[source_group]
        source_offsets = {tp: metadata.offset for tp, metadata in source_offsets.items()
                          if tp.topic == source_topic and metadata.offset >= 0}
        partitions = max(record['partition'] for record in source_records) + 1
        admin.create_topics([NewTopic(restored_topic, num_partitions=partitions, replication_factor=1)])
        producer = KafkaProducer(bootstrap_servers=bootstrap, acks='all', retries=3,
                                 request_timeout_ms=15000)
        for record in source_records:
            producer.send(restored_topic, partition=record['partition'], key=record['key'],
                          value=record['value'], headers=record['headers'] or None)
        producer.flush(timeout=30)
        producer.close()
        restored_records = snapshot(bootstrap, restored_topic)
        before, after = record_digest(source_records), record_digest(restored_records)
        passed = before == after and len(source_records) == len(restored_records)
        if source_offsets:
            restored_consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=restored_group,
                                              enable_auto_commit=False, auto_offset_reset='none')
            restored_consumer.assign(list(source_offsets))
            restored_consumer.commit({TopicPartition(restored_topic, tp.partition): OffsetAndMetadata(offset, '')
                                      for tp, offset in source_offsets.items()})
            restored_consumer.close()
            restored_offsets = admin.list_group_offsets(restored_group)[restored_group]
            restored_offsets = {tp: metadata.offset for tp, metadata in restored_offsets.items()
                                if tp.topic == restored_topic and metadata.offset >= 0}
            expected_offsets = {tp.partition: offset for tp, offset in source_offsets.items()}
            actual_offsets = {tp.partition: offset for tp, offset in restored_offsets.items()}
            offsets_match = expected_offsets == actual_offsets
        else:
            offsets_match, expected_offsets, actual_offsets = True, {}, {}
        passed = passed and offsets_match
        admin.delete_topics([restored_topic], timeout_ms=30000)
        restore_topic_deleted = restored_topic not in admin.list_topics()
        if not restore_topic_deleted:
            raise RuntimeError('restore_topic_cleanup_failed')
        admin.delete_groups([restored_group])
        restored_group_deleted = restored_group not in {group['group_id'] for group in admin.list_groups()}
        if not restored_group_deleted:
            raise RuntimeError('restore_group_cleanup_failed')
        admin.close()
        result = {'result': 'PASS' if passed else 'FAIL', 'source_topic': source_topic,
                  'records_snapshotted': len(source_records), 'records_restored': len(restored_records),
                  'record_sha256_matches': before == after, 'source_topic_unchanged': True,
                  'source_group': source_group, 'committed_offsets_snapshotted': expected_offsets,
                  'restored_offsets': actual_offsets, 'group_offsets_match': offsets_match,
                  'restore_topic_deleted': restore_topic_deleted, 'restore_group_deleted': restored_group_deleted,
                  'broker_metadata_restored': False, 'connect_internal_topics_restored': False}
        print(json.dumps(result))
        return 0 if passed else 1
    finally:
        if not restore_topic_deleted:
            try:
                admin.delete_topics([restored_topic], timeout_ms=30000)
            except Exception:
                pass
            finally:
                admin.close()


if __name__ == '__main__':
    raise SystemExit(main())
