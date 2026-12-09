import hashlib
from unittest.mock import Mock, patch
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from src.common.runtime import file_sha256
from src.module1.clean import clean_orders
from src.module1.stage_hdfs import LANDING_FILES, stage_landing, validate_clean_parquets, validate_events_parquet


@pytest.mark.parametrize("size", [0, 8 * 1024 * 1024 + 1])
def test_file_hash_covers_empty_and_multiblock_files(tmp_path, size):
    payload = b"x" * size
    source = tmp_path / "source"
    source.write_bytes(payload)
    assert file_sha256(source) == hashlib.sha256(payload).hexdigest()


@pytest.mark.parametrize("is_directory", [False, True])
def test_file_hash_propagates_filesystem_errors(tmp_path, is_directory):
    source = tmp_path / "source"
    if is_directory:
        source.mkdir()
    error = (IsADirectoryError, PermissionError) if is_directory else FileNotFoundError
    with pytest.raises(error) as raised:
        file_sha256(source)
    assert raised.value.filename == str(source)


def test_generator_widens_narrow_time_columns():
    from src.module1.generate import prepare_orders, order_time_parts, BASE_EPOCH_MS, DAY_MS
    from src.module1.config import SyntheticConfig

    orders = pd.DataFrame(
        {
            "order_id": pd.Series([3421083], dtype="int32"),
            "user_id": [1],
            "eval_set": ["prior"],
            "order_number": [1],
            "order_dow": pd.Series([0], dtype="int16"),
            "order_hour_of_day": pd.Series([23], dtype="int16"),
            "days_since_prior_order": [0.0],
        }
    )
    result = prepare_orders(orders, SyntheticConfig(time_mode="hash"))
    minutes, seconds = order_time_parts(orders.order_id, "hash", 42)
    minute, second = int(minutes[0]), int(seconds[0])
    assert (int(result.iloc[0].base_ms) - BASE_EPOCH_MS) % DAY_MS == (
        23 * 3600000 + minute * 60000 + second * 1000
    )
    # Deterministic hash mode must distribute across all 60 minutes (not just 3 values).
    sample_minutes, _ = order_time_parts(pd.Series(range(1, 501), dtype="int32"), "hash", 42)
    assert len(set(sample_minutes.tolist())) > 40


def source(path, dates=("2024-01-01", "2024-01-02") * 3):
    table = pa.table({"event_id": [str(i) for i in range(len(dates))], "synthetic_date": dates})
    pq.write_table(table, path, row_group_size=2)
    return table


def test_cap30_mask_tracks_rows_after_sort():
    orders = pd.DataFrame(
        {
            "order_id": [2, 1, 4, 3],
            "user_id": [1, 1, 2, 2],
            "order_number": [2, 1, 2, 1],
            "order_dow": [3, 0, 1, 0],
            "days_since_prior_order": [30.0, float("nan"), 1.0, float("nan")],
            "eval_set": ["prior"] * 4,
        }
    )
    cleaned, stats = clean_orders(orders)
    assert cleaned.set_index("order_id").loc[2, "days_since_prior_order"] == 31
    assert cleaned.set_index("order_id").loc[1, "days_since_prior_order"] == 0
    assert stats["dow_mismatch_after_recovery"] == 0


def test_webhdfs_must_not_accept_empty_single_hop_create(tmp_path):
    from src.module1.stage_hdfs import webhdfs_upload

    response = Mock(status_code=201, text="")
    with patch("src.module1.stage_hdfs.requests.put", return_value=response):
        with pytest.raises(RuntimeError, match="CREATE"):
            webhdfs_upload("/instacart/test", tmp_path / "not_uploaded")


def test_monotonic_violations_detects_order_level_inversion():
    from src.module1.generate import monotonic_violations

    df = pd.DataFrame({
        "user_id": [1, 1],
        "order_number": [1, 2],
        "add_to_cart_order": [1, 1],
        "event_time_epoch_ms": [5000, 2000],  # Order 2 has smaller timestamp than Order 1
    })
    assert monotonic_violations(df) == 1


def test_monotonic_violations_detects_item_level_inversion():
    from src.module1.generate import monotonic_violations

    df = pd.DataFrame({
        "user_id": [1, 1],
        "order_number": [1, 1],
        "add_to_cart_order": [1, 2],
        "event_time_epoch_ms": [5000, 4000],  # Item 2 has smaller timestamp than Item 1
    })
    assert monotonic_violations(df) == 1


def test_monotonic_violations_detects_timestamp_collisions():
    from src.module1.generate import monotonic_violations

    df = pd.DataFrame({
        "user_id": [1, 1],
        "order_number": [1, 2],
        "add_to_cart_order": [1, 1],
        "event_time_epoch_ms": [5000, 5000],  # Equal timestamp collision
    })
    assert monotonic_violations(df) == 1


def test_monotonic_violations_multi_user_and_clean_sequence():
    from src.module1.generate import monotonic_violations

    df_clean = pd.DataFrame({
        "user_id": [1, 1, 1, 2, 2],
        "order_number": [1, 1, 2, 1, 2],
        "add_to_cart_order": [1, 2, 1, 1, 1],
        "event_time_epoch_ms": [1000, 1030, 2000, 500, 1500],
    })
    assert monotonic_violations(df_clean) == 0

    df_multi = pd.DataFrame({
        "user_id": [1, 1, 2, 2],
        "order_number": [1, 2, 1, 2],
        "add_to_cart_order": [1, 1, 1, 1],
        "event_time_epoch_ms": [5000, 2000, 100, 200],  # user 1 has violation, user 2 is clean
    })
    assert monotonic_violations(df_multi) == 1


def test_generator_enforces_and_validates_monotonicity():
    from src.module1.generate import prepare_orders, expand_events, finalize, monotonic_violations
    from src.module1.config import SyntheticConfig

    orders = pd.DataFrame({
        "order_id": [101, 102],
        "user_id": [1, 1],
        "eval_set": ["prior", "prior"],
        "order_number": [1, 2],
        "order_dow": [0, 0],
        "order_hour_of_day": [10, 10],  # Same day and hour to test monotonicity guard
        "days_since_prior_order": [0.0, 0.0],
    })
    ops = pd.DataFrame({
        "order_id": [101, 101, 102, 102],
        "product_id": [1, 2, 1, 3],
        "add_to_cart_order": [1, 2, 1, 2],
        "reordered": [0, 0, 1, 0],
    })
    products = pd.DataFrame({
        "product_id": [1, 2, 3],
        "aisle_id": [10, 20, 30],
        "department_id": [1, 2, 3],
    })

    conf = SyntheticConfig(time_mode="uniform")
    stream = prepare_orders(orders, conf)
    ev = expand_events(stream, ops, products, conf)
    final = finalize(ev)

    assert monotonic_violations(final) == 0
    assert len(final) == 4
    # Ensure order 2 starts strictly after order 1 ends
    o1_max = final[final["order_id"] == 101]["event_time_epoch_ms"].max()
    o2_min = final[final["order_id"] == 102]["event_time_epoch_ms"].min()
    assert o2_min >= o1_max + 1000


def test_validate_clean_parquets_and_events_preflight_before_landing_upload(tmp_path):
    clean_dir = tmp_path / "clean"
    clean_dir.mkdir()
    for _, filename in LANDING_FILES:
        pq.write_table(pa.table({"x": [1]}), clean_dir / filename)
    pq.write_table(pa.table({"event_id": ["1_1"], "synthetic_date": ["2024-01-01"]}), tmp_path / "events.parquet")

    validate_clean_parquets(clean_dir)
    assert validate_events_parquet(tmp_path / "events.parquet") == 1

    (clean_dir / "order_products__prior.parquet").write_bytes(b"TRUNCATED_NO_FOOTER")
    with pytest.raises(ValueError, match="order_products__prior\\.parquet.*corrupted"):
        validate_clean_parquets(clean_dir)

    mock_client = Mock()
    with patch("src.module1.stage_hdfs.webhdfs_upload") as upload_mock:
        with pytest.raises(ValueError, match="order_products__prior\\.parquet"):
            stage_landing(mock_client, tmp_path, "http://namenode:9870", "root", clean_dir=clean_dir)
    upload_mock.assert_not_called()


def test_stage_landing_uploads_all_clean_parquets_and_events_atomically(tmp_path):
    from src.module1.stage_hdfs import main as stage_main

    clean_dir = tmp_path / "clean"
    clean_dir.mkdir()
    for _, filename in LANDING_FILES:
        pq.write_table(pa.table({"x": [1]}), clean_dir / filename)
    feed_dir = tmp_path / "feed"
    feed_dir.mkdir()
    pq.write_table(pa.table({"event_id": ["1_1"], "synthetic_date": ["2024-01-01"]}), feed_dir / "events.parquet")

    with (
        patch("src.module1.stage_hdfs.InsecureClient") as client_cls,
        patch("src.module1.stage_hdfs.ensure_dirs") as mkdir_mock,
        patch("src.module1.stage_hdfs.webhdfs_upload") as upload_mock,
    ):
        rc = stage_main(["--webhdfs", "http://namenode:9870", "--clean-dir", str(clean_dir), "--feed", str(feed_dir)])
    assert rc == 0
    client_cls.assert_called_once()
    assert mkdir_mock.call_count == 3
    uploaded_targets = sorted(call.args[0] for call in upload_mock.call_args_list)
    assert len(uploaded_targets) == 7
    assert "/instacart/landing/events.parquet" in uploaded_targets
    assert "/instacart/landing/orders.parquet" in uploaded_targets
