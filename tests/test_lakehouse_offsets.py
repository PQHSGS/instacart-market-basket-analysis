"""Incremental bounds include empty partitions and reject stale source state."""

from unittest.mock import Mock

import pytest

from src.module3.lakehouse_sink import incremental_start_offsets, _read_stored_next_offsets
from src.module3.kafka_utils import kafka_offset_bounds


def test_sparse_source_retains_empty_and_new_partitions():
    assert incremental_start_offsets(
        {"0": 3}, {"0": 0, "1": 0, "2": 0, "3": 0}, {"0": 5, "1": 0, "2": 4, "3": 0},
        fail_on_data_loss=True,
    ) == {"0": 3, "1": 0, "2": 0, "3": 0}


@pytest.mark.parametrize("prior,begin,end", [
    ({"0": 10}, {"0": 0}, {"0": 2}),
    ({"0": 1}, {"0": 2}, {"0": 4}),
    ({"0": 2, "1": 0}, {"0": 0}, {"0": 4}),
])
def test_incremental_bounds_reject_reset_loss_or_removed_partition(prior, begin, end):
    with pytest.raises(ValueError, match="reset"):
        incremental_start_offsets(prior, begin, end, fail_on_data_loss=True)


def test_explicit_data_loss_permission_only_skips_expired_offsets():
    assert incremental_start_offsets({"0": 1}, {"0": 2}, {"0": 4}, fail_on_data_loss=False) == {"0": 2}
    with pytest.raises(ValueError, match="reset"):
        incremental_start_offsets({"0": 10}, {"0": 0}, {"0": 4}, fail_on_data_loss=False)


def test_broker_bounds_include_empty_partitions(monkeypatch):
    import kafka
    from kafka import TopicPartition

    consumer = Mock()
    tps = [TopicPartition("events", p) for p in range(4)]
    consumer.partitions_for_topic.return_value = {0, 1, 2, 3}
    consumer.beginning_offsets.return_value = dict.fromkeys(tps, 0)
    consumer.end_offsets.return_value = {tp: 7 if tp.partition == 0 else 0 for tp in tps}
    monkeypatch.setattr(kafka, "KafkaConsumer", Mock(return_value=consumer))
    assert kafka_offset_bounds("broker:9092", "events") == (
        {"0": 0, "1": 0, "2": 0, "3": 0}, {"0": 7, "1": 0, "2": 0, "3": 0},
    )
    consumer.close.assert_called_once()


def test_checkpoint_from_another_topic_is_not_silently_overwritten():
    spark = Mock()
    spark.sql.return_value.collect.return_value = [("property", '{"other":{"0":3}}')]
    with pytest.raises(ValueError, match="different"):
        _read_stored_next_offsets(spark, "catalog.db.live_events", "events")
