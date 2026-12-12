"""Small real-broker regressions for parser, offsets and terminal cancellation state."""

from datetime import datetime, timezone
import json
import os
import uuid

import pytest


@pytest.mark.skipif(not os.environ.get("MODULE3_KAFKA_TEST_BOOTSTRAP"), reason="isolated Kafka fixture is not configured")
def test_kafka_iceberg_reset_sparse_offsets_and_quarantine(tmp_path):
    pytest.importorskip("pyspark")
    from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition

    from src.module3.config import Config, session
    from src.module3.dlq import route_poison_to_dlq
    from src.module3.kafka_utils import create_topic
    from src.module3.lakehouse_sink import load_iceberg_streaming_settings, reset_live_events, sync_kafka_to_iceberg

    bootstrap = os.environ["MODULE3_KAFKA_TEST_BOOTSTRAP"]
    topic = f"boundary-{uuid.uuid4().hex[:12]}"
    dlq = f"{topic}-dlq"
    created = []
    spark = producer = None

    def payload(event_id, order, action="purchase"):
        at = datetime(2026, 5, 1, 12, 0, int(action == "cancel"), tzinfo=timezone.utc)
        return {
            "event_id": event_id, "event_type": action, "order_id": order, "user_id": 7,
            "product_id": 20, "add_to_cart_order": 1, "reordered": True,
            "aisle_id": 24, "department_id": 4, "order_dow": 4, "order_hour_of_day": 12,
            "event_time_epoch_ms": int(at.timestamp() * 1000), "event_time_iso": at.isoformat(),
            "ingestion_time_epoch_ms": int(at.timestamp() * 1000),
        }

    def send(value, partition):
        raw = json.dumps(value).encode("utf-8") if isinstance(value, dict) else value
        producer.send(topic, partition=partition, value=raw).get(timeout=10)

    try:
        for name, partitions in [(topic, 4), (dlq, 1)]:
            create_topic(bootstrap, name, partitions)
            created.append(name)
        config = Config(root=tmp_path.as_uri(), master="local[2]", shuffle_partitions=2,
                        bootstrap_servers=bootstrap, topic=topic, dlq_topic=dlq)
        spark = session(config)
        target = load_iceberg_streaming_settings()["table_fqn"]
        producer = KafkaProducer(bootstrap_servers=bootstrap)
        send(payload("cancel-100", 100, "cancel"), 0)
        malformed = b"{" + b"x" * 600
        send(malformed, 0)
        first = sync_kafka_to_iceberg(spark, config)
        assert first["next_offsets"] == {"0": 2, "1": 0, "2": 0, "3": 0}
        assert first["cancellations_applied"] == 1

        count, samples = route_poison_to_dlq(spark, config, dict.fromkeys(first["next_offsets"], 0), first["next_offsets"])
        assert count == 1 and samples[0]["offset"] == 1
        consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
        try:
            tp = TopicPartition(dlq, 0)
            consumer.assign([tp])
            consumer.seek_to_beginning(tp)
            records = [record for batch in consumer.poll(timeout_ms=10000, max_records=2).values() for record in batch]
            assert len(records) == 1
            assert json.loads(records[0].value)["payload"] == malformed.decode("utf-8")
        finally:
            consumer.close()

        send(payload("late-purchase-100", 100), 2)
        send(payload("purchase-101", 101), 2)
        second = sync_kafka_to_iceberg(spark, config)
        assert second["next_offsets"] == {"0": 2, "1": 0, "2": 2, "3": 0}
        replayed = sync_kafka_to_iceberg(spark, config, starting_offsets="earliest")
        assert replayed["table_records"] == 2
        assert [row.order_id for row in spark.table(target).where("event_type = 'purchase'").collect()] == [101]

        historical = target.rsplit(".", 1)[0] + ".boundary_history"
        spark.sql(f"CREATE TABLE {historical} (value INT) USING iceberg")
        spark.sql(f"INSERT INTO {historical} VALUES (1)")
        producer.close()
        create_topic(bootstrap, topic, 4, reset=True)
        with pytest.raises(ValueError, match="outside retained broker bounds"):
            sync_kafka_to_iceberg(spark, config)
        reset_live_events(spark)
        producer = KafkaProducer(bootstrap_servers=bootstrap)
        send(payload("fresh-session", 200), 1)
        fresh = sync_kafka_to_iceberg(spark, config)
        assert fresh["next_offsets"] == {"0": 0, "1": 1, "2": 0, "3": 0}
        assert fresh["table_records"] == 1
        assert spark.table(historical).count() == 1
    finally:
        if producer is not None:
            producer.close()
        if spark is not None:
            spark.stop()
        if created:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap)
            try:
                admin.delete_topics(created)
            finally:
                admin.close()
