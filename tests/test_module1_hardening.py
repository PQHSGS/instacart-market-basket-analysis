from collections import Counter
import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.module1.config import SyntheticConfig
from src.module1 import clean as raw_clean
from src.module1.event_reader import SCHEMA_FIELDS, event_sort_key, iter_ordered_events
from src.module1.generate import expand_events, finalize, main as generate_main, prepare_orders, stage_fact_batches
from src.module1.producer import main as producer_main, publish_rows
from src.module1 import producer as replay


class _ParquetFixture:
    def __init__(self, value: bytes = b"staged"):
        self.value = value

    def to_parquet(self, path, index=False, compression=None):
        assert index is False
        assert compression is not None, "Module 1 publication must pin the Parquet codec"
        Path(path).write_bytes(self.value)


def _generation_fixture():
    orders = pd.DataFrame(
        {
            "order_id": [11, 12, 21, 22, 31, 32],
            "user_id": [1, 1, 2, 2, 3, 3],
            "eval_set": ["prior"] * 6,
            "order_number": [1, 2] * 3,
            "order_dow": [0, 2, 1, 4, 3, 5],
            "order_hour_of_day": [8, 9, 10, 11, 12, 13],
            "days_since_prior_order": [0, 2, 0, 3, 0, 2],
        }
    )
    products = pd.DataFrame(
        {"product_id": [1, 2], "aisle_id": [10, 20], "department_id": [1, 2]}
    )
    event_rows = []
    for order_id in orders.order_id:
        event_rows.extend(
            [
                (order_id, 1, 1, False),
                (order_id, 2, 2, True),
            ]
        )
    order_products = pd.DataFrame(
        event_rows,
        columns=["order_id", "product_id", "add_to_cart_order", "reordered"],
    )
    return orders, order_products, products


def _generate_in_batches(batch_users: int) -> pd.DataFrame:
    orders, order_products, products = _generation_fixture()
    config = SyntheticConfig(seed=987, time_mode="uniform")
    outputs = []
    users = sorted(orders.user_id.unique())
    for start in range(0, len(users), batch_users):
        selected = users[start : start + batch_users]
        stream = prepare_orders(orders[orders.user_id.isin(selected)], config)
        facts = order_products[order_products.order_id.isin(stream.order_id)]
        outputs.append(finalize(expand_events(stream, facts, products, config)))
    return pd.concat(outputs).sort_values("event_id").reset_index(drop=True)


def test_generation_is_invariant_to_user_batch_size():
    expected = _generate_in_batches(1)
    pd.testing.assert_frame_equal(expected, _generate_in_batches(2))
    pd.testing.assert_frame_equal(expected, _generate_in_batches(20))


def _event_rows():
    rows = []
    for index, timestamp in enumerate([3000, 1000, 2000, 1000, 4000]):
        rows.append(
            {
                "event_id": f"e{index}",
                "order_id": index + 1,
                "user_id": 10 - index,
                "product_id": 100 + index,
                "add_to_cart_order": 1,
                "reordered": False,
                "aisle_id": 1,
                "department_id": 1,
                "order_dow": 0,
                "order_hour_of_day": 0,
                "event_time_epoch_ms": timestamp,
                "event_time_iso": "2024-01-01T00:00:00.000000",
            }
        )
    return rows


def _write_events(path: Path, rows: list[dict]) -> None:
    pq.write_table(pa.Table.from_pylist(rows).select(SCHEMA_FIELDS), path, row_group_size=2)


def _write_raw_fixture(raw_dir: Path, *, reordered: str = "0", bad_train_order: str = "12") -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    tables = {
        "orders": (
            ["order_id", "user_id", "eval_set", "order_number", "order_dow", "order_hour_of_day", "days_since_prior_order"],
            [["11", "1", "prior", "1", "0", "8", ""], ["12", "1", "train", "2", "2", "9", "2"], ["21", "2", "test", "1", "3", "10", ""]],
        ),
        "order_products__prior": (
            ["order_id", "product_id", "add_to_cart_order", "reordered"],
            [["11", "1", "1", reordered]],
        ),
        "order_products__train": (
            ["order_id", "product_id", "add_to_cart_order", "reordered"],
            [[bad_train_order, "1", "1", "1"]],
        ),
        "products": (["product_id", "product_name", "aisle_id", "department_id"], [["1", "Product one", "10", "2"]]),
        "aisles": (["aisle_id", "aisle"], [["10", "Aisle one"]]),
        "departments": (["department_id", "department"], [["2", "Department two"]]),
    }
    for table, (headers, rows) in tables.items():
        pd.DataFrame(rows, columns=headers).to_csv(raw_dir / f"{table}.csv", index=False)


def test_raw_preflight_requires_all_six_tables_before_output_creation(tmp_path, monkeypatch, capsys):
    raw_dir = tmp_path / "data" / "raw"
    _write_raw_fixture(raw_dir)
    (raw_dir / "aisles.csv").unlink()
    output = tmp_path / "clean"
    monkeypatch.setattr(
        "sys.argv", ["clean", "--data-dir", str(tmp_path / "data"), "--output-dir", str(output)]
    )

    assert raw_clean.main() == 2
    assert "aisles.csv: required source file is missing" in capsys.readouterr().err
    assert not output.exists()


@pytest.mark.parametrize("table", ["order_products__prior", "order_products__train"])
@pytest.mark.parametrize("position", ["2", "3"])
def test_raw_preflight_rejects_cart_gaps_before_replacing_output(tmp_path, monkeypatch, capsys, table, position):
    data_dir = tmp_path / "data"
    _write_raw_fixture(data_dir / "raw")
    source = data_dir / "raw" / f"{table}.csv"
    frame = pd.read_csv(source, dtype="string", keep_default_na=False)
    frame.loc[0, "add_to_cart_order"] = position
    frame.to_csv(source, index=False)
    output = tmp_path / "clean"
    _mark_owned_output(output)
    monkeypatch.setattr("sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)])
    assert raw_clean.main() == 2
    assert "contiguous 1..N" in capsys.readouterr().err
    assert all((output / name).read_bytes() == b"old" for name in raw_clean._CLEAN_OUTPUT_FILES)


def test_weekday_gate_rejects_inconsistent_gap_before_publication(tmp_path, monkeypatch, capsys):
    data_dir = tmp_path / "data"
    _write_raw_fixture(data_dir / "raw")
    source = data_dir / "raw" / "orders.csv"
    frame = pd.read_csv(source, dtype="string", keep_default_na=False)
    frame.loc[1, "days_since_prior_order"] = "7"
    frame.to_csv(source, index=False)
    output = tmp_path / "clean"
    monkeypatch.setattr("sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)])
    assert raw_clean.main() == 2
    assert "weekday progression" in capsys.readouterr().err
    assert not output.exists()


def test_capped_gap_reconstruction_passes_weekday_gate():
    frame = pd.DataFrame({
        "user_id": [1] * 8, "order_number": list(range(1, 9)),
        "order_dow": [0, 0, 1, 2, 3, 4, 5, 6],
        "days_since_prior_order": [float("nan")] + [30.] * 7,
        "eval_set": ["prior"] * 8,
    })
    cleaned, stats = raw_clean.clean_orders(frame)
    assert stats["dow_mismatch_after_recovery"] == 0
    assert cleaned.days_since_prior_order.iloc[1:].between(30, 36).all()


@pytest.mark.parametrize("last_position", [2, 3])
def test_cart_sequence_checks_internal_gaps(tmp_path, last_position):
    data_dir = tmp_path / "data"
    raw = data_dir / "raw"
    _write_raw_fixture(raw)
    products = pd.read_csv(raw / "products.csv")
    products.loc[1] = [2, "Second product", 10, 2]
    products.to_csv(raw / "products.csv", index=False)
    prior = pd.read_csv(raw / "order_products__prior.csv")
    prior.loc[1] = [11, 2, last_position, 0]
    prior.to_csv(raw / "order_products__prior.csv", index=False)
    if last_position == 3:
        with pytest.raises(raw_clean.RawInputValidationError, match="contiguous 1..N"):
            raw_clean.load_raw(data_dir)
    else:
        assert len(raw_clean.load_raw(data_dir)["order_products__prior"]) == 2


def test_kubernetes_synthetic_fixture_passes_all_cleaning_gates(tmp_path, monkeypatch):
    from scripts.k8s.common import write_fixture
    data_dir = tmp_path / "data"
    write_fixture(data_dir / "raw")
    monkeypatch.setattr("sys.argv", ["clean", "--data-dir", str(data_dir)])
    assert raw_clean.main() == 0
    orders = pd.read_parquet(data_dir / "clean" / "orders.parquet")
    assert len(orders) == 48
    assert len(pd.read_parquet(data_dir / "clean" / "order_products__prior.parquet")) == 72


def test_raw_preflight_rejects_lossy_reordered_flag_before_writing_outputs(tmp_path, monkeypatch, capsys):
    data_dir = tmp_path / "data"
    _write_raw_fixture(data_dir / "raw", reordered="2")
    output = tmp_path / "clean"
    monkeypatch.setattr(
        "sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)]
    )

    assert raw_clean.main() == 2
    error = capsys.readouterr().err
    assert "order_products__prior.csv row 2: reordered must be an integer in [0, 1]" in error
    assert not output.exists()


@pytest.mark.parametrize("table,column,value,diagnostic", [
    ("orders", "days_since_prior_order", "", "valid only for order_number 1"),
    ("orders", "days_since_prior_order", "synthetic_source_value", "finite number in [0, 30]"),
    ("orders", "order_id", "2147483648", "order_id must be an integer"),
    ("order_products__train", "reordered", "2", "reordered must be an integer in [0, 1]"),
    ("order_products__prior", "reordered", "synthetic_source_value", "reordered must be an integer in [0, 1]"),
    ("order_products__train", "order_id", "11", "does not belong to eval_set train"),
    ("products", "aisle_id", "999", "aisle_id does not exist"),
])
def test_invalid_raw_pipeline_preserves_published_output(
    tmp_path, monkeypatch, capsys, table, column, value, diagnostic
):
    data_dir = tmp_path / "data"
    _write_raw_fixture(data_dir / "raw")
    output = tmp_path / "clean"
    monkeypatch.setattr("sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)])
    assert raw_clean.main() == 0
    previous = {path.name: path.read_bytes() for path in output.iterdir()}
    source = data_dir / "raw" / f"{table}.csv"
    frame = pd.read_csv(source, dtype="string", keep_default_na=False)
    frame.loc[1 if table == "orders" else 0, column] = value
    frame.to_csv(source, index=False)
    capsys.readouterr()
    assert raw_clean.main() == 2
    captured = capsys.readouterr()
    assert diagnostic in captured.err
    assert "synthetic_source_value" not in captured.err + captured.out
    assert {path.name: path.read_bytes() for path in output.iterdir()} == previous


def test_valid_raw_pipeline_preserves_first_order_gap_and_boolean_contract(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    _write_raw_fixture(data_dir / "raw")
    monkeypatch.setattr("sys.argv", ["clean", "--data-dir", str(data_dir)])
    assert raw_clean.main() == 0
    orders = pd.read_parquet(data_dir / "clean" / "orders.parquet")
    assert orders.days_since_prior_order.tolist() == [0.0, 2.0, 0.0]
    assert orders.dspo_raw.isna().tolist() == [True, False, True]
    for table, expected in (("prior", [False]), ("train", [True])):
        frame = pd.read_parquet(data_dir / "clean" / f"order_products__{table}.parquet")
        assert frame.reordered.tolist() == expected
        assert str(frame.reordered.dtype) == "bool"


def test_raw_preflight_rejects_order_hour_above_documented_domain(tmp_path, monkeypatch, capsys):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    _write_raw_fixture(raw_dir)
    orders_path = raw_dir / "orders.csv"
    orders = pd.read_csv(orders_path, dtype="string", keep_default_na=False)
    orders.loc[0, "order_hour_of_day"] = "24"
    orders.to_csv(orders_path, index=False)
    output = tmp_path / "clean"
    monkeypatch.setattr(
        "sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)]
    )

    assert raw_clean.main() == 2
    assert "orders.csv row 2: order_hour_of_day must be an integer in [0, 23]" in capsys.readouterr().err
    assert not output.exists()


def test_raw_preflight_accepts_zero_padded_order_hour_as_decimal_eight(tmp_path):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    _write_raw_fixture(raw_dir)
    orders_path = raw_dir / "orders.csv"
    orders = pd.read_csv(orders_path, dtype="string", keep_default_na=False)
    orders.loc[0, "order_hour_of_day"] = "08"
    orders.to_csv(orders_path, index=False)

    tables = raw_clean.load_raw(data_dir)
    coerced = raw_clean._coerce_raw_tables(tables)

    assert coerced["orders"].loc[0, "order_hour_of_day"] == 8


def test_raw_preflight_rejects_incompatible_foreign_key_before_writing_outputs(tmp_path, monkeypatch, capsys):
    data_dir = tmp_path / "data"
    _write_raw_fixture(data_dir / "raw", bad_train_order="999")
    output = tmp_path / "clean"
    monkeypatch.setattr(
        "sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)]
    )

    assert raw_clean.main() == 2
    assert "order_products__train.csv row 2: order_id does not exist in orders.csv" in capsys.readouterr().err
    assert not output.exists()


def test_raw_preflight_rejects_keys_that_would_alias_after_integer_coercion(tmp_path, monkeypatch, capsys):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    _write_raw_fixture(raw_dir)
    prior_path = raw_dir / "order_products__prior.csv"
    prior = pd.read_csv(prior_path, dtype="string", keep_default_na=False)
    prior.loc[0, "order_id"] = "011"
    prior.to_csv(prior_path, index=False)
    output = tmp_path / "clean"
    monkeypatch.setattr(
        "sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)]
    )

    assert raw_clean.main() == 2
    assert "order_products__prior.csv row 2: order_id must be an integer" in capsys.readouterr().err
    assert not output.exists()


def test_raw_preflight_keeps_first_order_null_and_accepts_reordered_columns(tmp_path):
    raw_dir = tmp_path / "data" / "raw"
    _write_raw_fixture(raw_dir)
    path = raw_dir / "orders.csv"
    frame = pd.read_csv(path, dtype="string", keep_default_na=False)
    frame = frame[list(reversed(frame.columns))]
    frame.to_csv(path, index=False)

    tables = raw_clean.load_raw(tmp_path / "data")

    assert len(tables) == 6
    assert pd.isna(tables["orders"].loc[0, "days_since_prior_order"])
    assert tables["order_products__prior"].loc[0, "reordered"] == 0


@pytest.mark.parametrize("gap", ["0", "2", "2.5", "30"])
def test_raw_gap_accepts_blank_first_orders_and_bounded_numeric_gaps(tmp_path, gap):
    data_dir = tmp_path / "data"
    _write_raw_fixture(data_dir / "raw")
    source = data_dir / "raw" / "orders.csv"
    orders = pd.read_csv(source, dtype="string", keep_default_na=False)
    orders.loc[1, "days_since_prior_order"] = gap
    orders.to_csv(source, index=False)

    loaded = raw_clean.load_raw(data_dir)["orders"]

    assert loaded["days_since_prior_order"].isna().tolist() == [True, False, True]
    assert loaded.loc[1, "days_since_prior_order"] == float(gap)
    assert str(loaded["days_since_prior_order"].dtype) == "float32"


@pytest.mark.parametrize("row", [0, 1])
@pytest.mark.parametrize("missing", [pd.NA, float("nan")], ids=["pd.NA", "NaN"])
def test_raw_gap_rejects_missing_scalars_with_a_diagnostic(tmp_path, row, missing):
    raw_dir = tmp_path / "data" / "raw"
    _write_raw_fixture(raw_dir)
    tables = {
        name: pd.read_csv(raw_dir / f"{name}.csv", dtype="string", keep_default_na=False)
        for name in raw_clean.RAW_COLUMNS
    }
    tables["orders"].loc[row, "days_since_prior_order"] = missing

    with pytest.raises(raw_clean.RawInputValidationError) as failure:
        raw_clean._validate_raw_tables(tables)

    if row == 0:
        assert failure.value.diagnostics == (
            "orders.csv row 2: days_since_prior_order must be blank or a finite number in [0, 30]",
            "orders.csv row 2: days_since_prior_order must be blank for order_number 1",
        )
    else:
        assert failure.value.diagnostics == (
            f"orders.csv row {row + 2}: days_since_prior_order must be blank or a finite number in [0, 30]",
        )


@pytest.mark.parametrize(
    "gap",
    ["", "bad", " ", "NA", "NaN", "inf", "-inf", "Infinity", "1e309", "-0.01", "30.01", "9" * 400],
    ids=["blank", "malformed", "whitespace", "NA", "NaN", "inf", "-inf", "Infinity",
         "exponent", "negative", "above-cap", "overflow"],
)
def test_raw_gap_invalid_input_keeps_diagnostics_and_existing_publication(tmp_path, monkeypatch, capsys, gap):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    _write_raw_fixture(raw_dir)
    source = raw_dir / "orders.csv"
    orders = pd.read_csv(source, dtype="string", keep_default_na=False)
    orders.loc[1, "days_since_prior_order"] = gap
    orders.to_csv(source, index=False)
    raw_before = {path.name: path.read_bytes() for path in raw_dir.iterdir()}
    output = tmp_path / "clean"
    _mark_owned_output(output)
    previous = {path.name: path.read_bytes() for path in output.iterdir()}
    monkeypatch.setattr("sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)])

    assert raw_clean.main() == 2

    diagnostic = (
        "a blank days_since_prior_order is valid only for order_number 1"
        if gap == "" else "days_since_prior_order must be blank or a finite number in [0, 30]"
    )
    assert capsys.readouterr().err == f"raw input preflight failed: orders.csv row 3: {diagnostic}\n"
    assert {path.name: path.read_bytes() for path in raw_dir.iterdir()} == raw_before
    assert {path.name: path.read_bytes() for path in output.iterdir()} == previous


def test_raw_gap_six_file_cleaning_publishes_expected_values_and_schema(tmp_path, monkeypatch, capsys):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    _write_raw_fixture(raw_dir)
    raw_before = {path.name: path.read_bytes() for path in raw_dir.iterdir()}
    output = tmp_path / "clean"
    monkeypatch.setattr(
        "sys.argv", ["clean", "--data-dir", str(data_dir), "--output-dir", str(output)]
    )

    assert raw_clean.main() == 0

    captured = capsys.readouterr()
    assert captured.err == ""
    assert "first-order NaN gaps -> 0            : 2" in captured.out
    assert {path.name for path in output.iterdir()} == raw_clean._CLEAN_OUTPUT_FILES | {
        raw_clean._CLEAN_OUTPUT_MANIFEST
    }
    expected_rows = {"orders": 3, "order_products__prior": 1, "order_products__train": 1,
                     "products": 1, "aisles": 1, "departments": 1}
    for table, count in expected_rows.items():
        parquet = pq.read_table(output / f"{table}.parquet")
        assert parquet.num_rows == count
        for column, dtype in raw_clean.RAW_DATA_TYPES[table].items():
            if column == "reordered":
                assert parquet.schema.field(column).type == pa.bool_()
            elif dtype.startswith(("int", "float")):
                assert parquet.schema.field(column).type == pa.from_numpy_dtype(dtype)
    orders = pd.read_parquet(output / "orders.parquet")
    assert orders["days_since_prior_order"].tolist() == [0.0, 2.0, 0.0]
    assert orders["dspo_raw"].isna().tolist() == [True, False, True]
    assert not orders["cap_recovered"].any()
    assert {path.name: path.read_bytes() for path in raw_dir.iterdir()} == raw_before


def _clean_output_frames(value: bytes = b"new"):
    return {name: _ParquetFixture(value) for name in raw_clean._CLEAN_OUTPUT_FILES}


def _mark_owned_output(path: Path, value: bytes = b"old") -> None:
    path.mkdir()
    for name in raw_clean._CLEAN_OUTPUT_FILES:
        (path / name).write_bytes(value)
    (path / raw_clean._CLEAN_OUTPUT_MANIFEST).write_text(
        __import__("json").dumps({"schema_version": 1, "files": sorted(raw_clean._CLEAN_OUTPUT_FILES)}),
        encoding="utf-8",
    )


def test_clean_publication_rejects_raw_input_overlap_without_touching_sources(tmp_path):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True)
    source = raw_dir / "orders.csv"
    source.write_bytes(b"raw sentinel")

    for output in (raw_dir, data_dir):
        try:
            raw_clean._validate_publication_paths(data_dir, output)
        except ValueError as exc:
            assert "overlap" in str(exc)
        else:
            raise AssertionError(f"unsafe output path was accepted: {output}")
    assert source.read_bytes() == b"raw sentinel"


def test_clean_publication_rejects_symlink_aliases(tmp_path):
    if os.name == "nt":
        pytest.skip("directory symlinks require POSIX or Windows Developer Mode")
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True)
    alias = tmp_path / "alias"
    alias.symlink_to(data_dir, target_is_directory=True)

    try:
        raw_clean._validate_publication_paths(data_dir, alias / "raw" / "clean")
    except ValueError as exc:
        assert "symlink" in str(exc)
    else:
        raise AssertionError("symlinked output parent was accepted")


def test_clean_publication_replaces_only_owned_outputs_and_preserves_raw(tmp_path):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True)
    source = raw_dir / "orders.csv"
    source.write_bytes(b"raw sentinel")
    output = data_dir / "clean"

    raw_clean._validate_publication_paths(data_dir, output)
    raw_clean._write_outputs_atomically(output, _clean_output_frames())
    raw_clean._write_outputs_atomically(output, _clean_output_frames(b"replacement"))

    assert source.read_bytes() == b"raw sentinel"
    assert {path.name for path in output.iterdir()} == raw_clean._CLEAN_OUTPUT_FILES | {
        raw_clean._CLEAN_OUTPUT_MANIFEST
    }
    assert all((output / name).read_bytes() == b"replacement" for name in raw_clean._CLEAN_OUTPUT_FILES)


def test_clean_publication_rejects_foreign_files_and_keeps_output_and_input(tmp_path):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True)
    source = raw_dir / "orders.csv"
    source.write_bytes(b"raw sentinel")
    output = data_dir / "clean"
    output.mkdir()
    foreign = output / "keep-me.txt"
    foreign.write_text("foreign sentinel", encoding="utf-8")

    try:
        raw_clean._write_outputs_atomically(output, _clean_output_frames())
    except ValueError as exc:
        assert "unrecognized" in str(exc)
    else:
        raise AssertionError("unrecognized output content was accepted")

    assert source.read_bytes() == b"raw sentinel"
    assert foreign.read_text(encoding="utf-8") == "foreign sentinel"
    assert sorted(path.name for path in output.iterdir()) == ["keep-me.txt"]


def test_clean_publication_staging_failure_preserves_prior_output(tmp_path):
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True)
    source = raw_dir / "orders.csv"
    source.write_bytes(b"raw sentinel")
    output = data_dir / "clean"
    _mark_owned_output(output)
    previous = {name: (output / name).read_bytes() for name in raw_clean._CLEAN_OUTPUT_FILES}

    class _FailingFixture(_ParquetFixture):
        def to_parquet(self, path, index=False, compression=None):
            raise OSError("synthetic staging failure")

    frames = _clean_output_frames()
    frames[next(iter(frames))] = _FailingFixture()
    try:
        raw_clean._write_outputs_atomically(output, frames)
    except OSError as exc:
        assert "synthetic staging failure" in str(exc)
    else:
        raise AssertionError("staging failure was not propagated")

    assert source.read_bytes() == b"raw sentinel"
    assert {name: (output / name).read_bytes() for name in raw_clean._CLEAN_OUTPUT_FILES} == previous


def test_clean_order_products_preserves_large_valid_cart_positions():
    values = pd.DataFrame({"reordered": [0, 1], "add_to_cart_order": [32768, 70000]})

    result = raw_clean.clean_order_products(values)

    assert result["add_to_cart_order"].tolist() == [32768, 70000]
    assert str(result["add_to_cart_order"].dtype) == "int32"


def test_external_merge_orders_limits_and_bounds_chunks(tmp_path):
    path = tmp_path / "events.parquet"
    rows = _event_rows()
    _write_events(path, rows)
    stats = {}
    actual = list(
        iter_ordered_events(
            path,
            limit=4,
            chunk_rows=2,
            merge_fan_in=2,
            reader_batch_rows=1,
            stats=stats,
        )
    )
    assert actual == sorted(rows, key=event_sort_key)[:4]
    assert stats["source_rows"] == 5
    assert stats["emitted_rows"] == 4
    assert stats["max_chunk_rows"] <= 2
    assert stats["initial_runs"] == 3
    assert stats["merge_passes"] >= 1


def test_sorted_input_limit_stops_source_iteration(tmp_path):
    path = tmp_path / "events.parquet"
    rows = sorted(_event_rows(), key=event_sort_key)
    _write_events(path, rows)
    stats = {}
    actual = list(iter_ordered_events(path, limit=2, input_sorted=True, stats=stats))
    assert actual == rows[:2]
    assert stats["source_rows"] == stats["emitted_rows"] == 2


@pytest.mark.parametrize("batch_users", [1, 100])
def test_generate_sort_by_event_time_preserves_partition_columns(tmp_path, monkeypatch, batch_users):
    orders, prior, products = _generation_fixture()
    clean_dir = tmp_path / "clean"
    out_dir = tmp_path / "out"
    clean_dir.mkdir()
    orders.to_parquet(clean_dir / "orders.parquet", index=False)
    prior.to_parquet(clean_dir / "order_products__prior.parquet", index=False)
    prior.iloc[0:0].to_parquet(clean_dir / "order_products__train.parquet", index=False)
    products.to_parquet(clean_dir / "products.parquet", index=False)
    original_read = pd.read_parquet

    def bounded_read(path, *args, **kwargs):
        assert Path(path).name not in {"order_products__prior.parquet", "order_products__train.parquet"}
        return original_read(path, *args, **kwargs)

    monkeypatch.setattr(pd, "read_parquet", bounded_read)

    assert generate_main(
        ["--data-dir", str(clean_dir), "--output-dir", str(out_dir), "--batch-users", str(batch_users), "--sort-by-event-time"]
    ) == 0

    table = pq.read_table(out_dir / "events.parquet")
    assert table["synthetic_date"].null_count == 0
    assert table["order_number"].null_count == 0
    rows = table.select(["event_time_epoch_ms", "user_id", "order_id", "add_to_cart_order", "event_id"]).to_pylist()
    assert rows == sorted(rows, key=event_sort_key)


class _Future:
    def __init__(self, error=None):
        self.error = error

    def add_callback(self, callback):
        if self.error is None:
            callback(object())
        return self

    def add_errback(self, callback):
        if self.error is not None:
            callback(self.error)
        return self


class _Producer:
    def __init__(self, fail_index=None):
        self.fail_index = fail_index
        self.sent = []
        self.closed = False

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))
        error = RuntimeError("delivery failed") if len(self.sent) - 1 == self.fail_index else None
        return _Future(error)

    def flush(self, timeout):
        assert timeout == 30

    def close(self, timeout):
        assert timeout == 10
        self.closed = True


def test_delivery_acknowledgement_accounting_success_and_failure():
    rows = _event_rows()[:3]
    success, _ = publish_rows(
        _Producer(),
        rows,
        topic="events",
        replay_speed=0,
        target_events_per_second=0,
        start_delay_seconds=0,
    )
    assert (success["attempted_events"], success["acked_events"], success["failed_events"]) == (
        3,
        3,
        0,
    )

    failed, _ = publish_rows(
        _Producer(fail_index=1),
        rows,
        topic="events",
        replay_speed=0,
        target_events_per_second=0,
        start_delay_seconds=0,
    )
    assert (failed["attempted_events"], failed["acked_events"], failed["failed_events"]) == (
        3,
        2,
        1,
    )
    assert "delivery failed" in failed["failure_samples"][0]


def test_producer_returns_nonzero_and_writes_receipt_on_delivery_failure(tmp_path):
    receipt = tmp_path / "receipt.json"
    with (
        patch("src.module1.producer.iter_ordered_events", return_value=iter(_event_rows()[:1])),
        patch("src.module1.producer.build_producer", return_value=_Producer(fail_index=0)),
    ):
        code = producer_main(
            [
                "--feed",
                str(tmp_path),
                "--limit-events",
                "1",
                "--replay-speed",
                "0",
                "--receipt",
                str(receipt),
            ]
        )
    assert code == 1
    payload = __import__("json").loads(receipt.read_text())
    assert payload["attempted_events"] == payload["failed_events"] == 1
    assert payload["acked_events"] == 0


class _LifecycleProducer(_Producer):
    def __init__(self, *, flush_error=False, close_error=False, pending=False):
        super().__init__()
        self.flush_error = flush_error
        self.close_error = close_error
        self.pending = pending
        self.flush_calls = 0
        self.close_calls = 0
        self.acknowledge = None

    def send(self, topic, key, value):
        if not self.pending:
            return super().send(topic, key, value)
        self.sent.append((topic, key, value))
        future = MagicMock()
        future.add_callback.side_effect = lambda callback: setattr(self, "acknowledge", callback)
        return future

    def flush(self, timeout):
        super().flush(timeout)
        self.flush_calls += 1
        if self.flush_error:
            raise RuntimeError("synthetic flush failure")

    def close(self, timeout):
        super().close(timeout)
        self.close_calls += 1
        if self.close_error:
            raise RuntimeError("synthetic close failure")


def _publish(producer, rows, **overrides):
    options = dict(topic="events", replay_speed=0, target_events_per_second=0, start_delay_seconds=0)
    return publish_rows(producer, rows, **(options | overrides))


@pytest.mark.parametrize("published", [0, 2])
@pytest.mark.parametrize("cleanup_failure", [False, True])
def test_iterator_failure_always_cleans_producer_and_preserves_primary_error(
    monkeypatch, capsys, published, cleanup_failure
):
    accounting = replay.DeliveryAccounting()
    monkeypatch.setattr(replay, "DeliveryAccounting", lambda: accounting)
    producer = _LifecycleProducer(flush_error=cleanup_failure, close_error=cleanup_failure)
    primary = ValueError("synthetic iterator failure")

    def rows():
        yield from _event_rows()[:published]
        raise primary

    with pytest.raises(ValueError) as raised:
        _publish(producer, rows())
    assert raised.value is primary
    assert producer.flush_calls == producer.close_calls == 1
    assert accounting.attempted_events == accounting.acked_events == published
    assert accounting.failed_events == 0
    if cleanup_failure:
        error = capsys.readouterr().err
        assert "synthetic flush failure" in error
        assert "synthetic close failure" in error


@pytest.mark.parametrize("failure", ["message", "throttle", "start_delay", "publication"])
def test_other_replay_failures_always_clean_resources(monkeypatch, failure):
    producer = _LifecycleProducer()
    options = {}
    if failure == "message":
        monkeypatch.setattr(replay, "build_message", MagicMock(side_effect=ValueError("synthetic failure")))
    elif failure == "publication":
        monkeypatch.setattr(replay, "send_tracked", MagicMock(side_effect=ValueError("synthetic failure")))
    else:
        monkeypatch.setattr(replay.time, "sleep", MagicMock(side_effect=ValueError("synthetic failure")))
        options = {"start_delay_seconds": 1} if failure == "start_delay" else {"target_events_per_second": 0.001}
    with pytest.raises(ValueError, match="synthetic failure"):
        _publish(producer, _event_rows()[:2], **options)
    assert producer.flush_calls == producer.close_calls == 1


@pytest.mark.parametrize("flush_error,close_error,pending", [
    (False, False, False), (True, False, False), (False, True, False),
    (True, True, True), (False, False, True),
])
def test_cleanup_accounting_and_cli_exit_status(tmp_path, monkeypatch, flush_error, close_error, pending):
    producer = _LifecycleProducer(flush_error=flush_error, close_error=close_error, pending=pending)
    monkeypatch.setattr(replay, "iter_ordered_events", lambda *_, **__: iter(_event_rows()[:1]))
    monkeypatch.setattr(replay, "build_producer", lambda _: producer)
    path = tmp_path / "receipt.json"
    code = producer_main(["--feed", str(tmp_path), "--receipt", str(path), "--replay-speed", "0"])
    assert code == int(flush_error or close_error or pending)
    receipt = __import__("json").loads(path.read_text())
    assert receipt["attempted_events"] == receipt["acked_events"] + receipt["failed_events"] == 1
    assert receipt["acked_events"] == int(not pending)
    assert receipt["failed_events"] == int(pending)
    assert len(receipt["lifecycle_errors"]) == int(flush_error) + int(close_error)
    assert producer.flush_calls == producer.close_calls == 1


def test_unresolved_delivery_is_not_counted_twice_after_cleanup_failure(monkeypatch):
    accounting = replay.DeliveryAccounting()
    monkeypatch.setattr(replay, "DeliveryAccounting", lambda: accounting)
    producer = _LifecycleProducer(flush_error=True, close_error=True, pending=True)
    receipt, _ = _publish(producer, _event_rows()[:1])
    producer.acknowledge(object())
    assert accounting.attempted_events == accounting.acked_events + accounting.failed_events == 1
    assert receipt["acked_events"] == accounting.acked_events == 0


def test_iterator_failure_returns_nonzero_without_success_receipt(tmp_path, monkeypatch, capsys):
    producer = _LifecycleProducer()

    def rows(*_, **__):
        yield _event_rows()[0]
        raise ValueError("synthetic iterator failure")

    monkeypatch.setattr(replay, "iter_ordered_events", rows)
    monkeypatch.setattr(replay, "build_producer", lambda _: producer)
    receipt = tmp_path / "receipt.json"
    assert producer_main(["--feed", str(tmp_path), "--receipt", str(receipt), "--replay-speed", "0"]) == 1
    assert producer.flush_calls == producer.close_calls == 1
    assert not receipt.exists()
    output = capsys.readouterr().out
    assert "synthetic iterator failure" in output
    assert "[done ]" not in output


def test_fact_staging_survives_writer_eviction_and_preserves_both_sources(tmp_path, monkeypatch):
    clean = tmp_path / "clean"
    staging = tmp_path / "staging"
    clean.mkdir()
    staging.mkdir()
    prior = pd.DataFrame({"order_id": [1, 2, 1, 2], "product_id": [10, 20, 30, 40], "add_to_cart_order": [1, 1, 2, 2], "reordered": [False] * 4})
    train = pd.DataFrame({"order_id": [3, 4], "product_id": [50, 60], "add_to_cart_order": [1, 1], "reordered": [True, True]})
    prior.to_parquet(clean / "order_products__prior.parquet", index=False)
    train.to_parquet(clean / "order_products__train.parquet", index=False)
    original = pq.ParquetWriter
    active = 0
    peak = 0

    class TrackedWriter:
        def __init__(self, *args, **kwargs):
            nonlocal active, peak
            self.writer = original(*args, **kwargs)
            active += 1
            peak = max(peak, active)

        def write_table(self, table):
            assert table.num_rows <= 1
            self.writer.write_table(table)

        def close(self):
            nonlocal active
            self.writer.close()
            active -= 1

    monkeypatch.setattr(pq, "ParquetWriter", TrackedWriter)
    paths = stage_fact_batches(clean, pd.Series({1: 0, 2: 1, 3: 0, 4: 1}), staging, 1, 1, allow_unselected=False)
    actual = [tuple(row) for path in paths.values() for row in pd.read_parquet(path).itertuples(index=False, name=None)]
    expected = list(prior.itertuples(index=False, name=None)) + list(train.itertuples(index=False, name=None))
    assert Counter(actual) == Counter(expected)
    assert peak == 1 and active == 0
    assert len(list(staging.rglob("*.parquet"))) > len(paths)


def test_full_synthesis_rejects_unmapped_facts(tmp_path):
    clean = tmp_path / "clean"
    clean.mkdir()
    facts = pd.DataFrame({"order_id": [999], "product_id": [10], "add_to_cart_order": [1], "reordered": [False]})
    facts.to_parquet(clean / "order_products__prior.parquet", index=False)
    with pytest.raises(ValueError, match="outside prior/train scope"):
        stage_fact_batches(clean, pd.Series({1: 0}), tmp_path, 1, 1, allow_unselected=False)
