import csv
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest

from scripts import transformation as t
from simulation.generate_dummy_data import generate, datasets


@pytest.fixture
def batch(tmp_path):
    generate(root=tmp_path)
    return tmp_path


def process(root, source="motorkux", entity="customer", run="test-run"):
    metadata = t.inspect_data(source, entity, root, run)
    transformed = t.transform(source, entity, metadata, run, root)
    return t.save_to_l1(source, entity, transformed, run, root)


@pytest.mark.parametrize("scenario,available", [
    ("all_data", 6), ("motorkux_empty", 3), ("astranet_empty", 3),
    ("all_empty", 0), ("partial_data", 4), ("header_only", 0), ("zero_byte", 0)])
def test_availability_scenarios(tmp_path, scenario, available):
    generate(scenario, root=tmp_path)
    count = sum(t.inspect_data(s, e, tmp_path)["status"] == "AVAILABLE"
                for s, es in t.SOURCES.items() for e in es)
    assert count == available


@pytest.mark.parametrize("scenario,error", [("corrupt_data", csv.Error), ("invalid_schema", ValueError)])
def test_bad_csv_fails(tmp_path, scenario, error):
    generate(scenario, root=tmp_path)
    entity = "sales" if scenario == "corrupt_data" else "customer"
    with pytest.raises(error):
        t.inspect_data("motorkux", entity, tmp_path)


def test_directory_missing_and_permission_denied(batch, monkeypatch):
    with pytest.raises(FileNotFoundError):
        t.inspect_data("motorkux", "customer", batch / "missing")
    original = Path.iterdir
    def denied(path):
        if path == batch / "staging" / "motorkux":
            raise PermissionError("denied")
        return original(path)
    monkeypatch.setattr(Path, "iterdir", denied)
    with pytest.raises(PermissionError):
        t.inspect_data("motorkux", "customer", batch)


@pytest.mark.parametrize("scenario,suffix", [("all_data", "transform"), ("all_empty", "no_data")])
def test_fully_qualified_branch(tmp_path, scenario, suffix):
    from scripts.check_protocol import choose_branch
    generate(scenario, root=tmp_path)
    metadata = t.inspect_data("motorkux", "sales", tmp_path)
    status = "NEW_DATA" if metadata["status"] == "AVAILABLE" else "NO_DATA"
    assert choose_branch({"status": status}, "motorkux.sales") == f"motorkux.sales.{suffix}"


@pytest.mark.parametrize("source,entity", [(s, e) for s, es in t.SOURCES.items() for e in es])
def test_transform_save_cleanup_and_rerun(batch, source, entity):
    metadata = process(batch, source, entity)
    output = Path(metadata["output_path"])
    frame = pd.read_csv(output)
    assert len(frame) == metadata["input_rows"]
    assert set(frame.source_system) == {source}
    assert frame.processed_at.str.endswith("+00:00").all()
    if entity == "customer":
        assert frame.customer_name.str.isupper().all()
        assert frame.email.str.islower().all()
    elif entity == "sales":
        assert (frame.total_amount == frame.quantity * frame.unit_price).all()
    elif entity == "inventory":
        assert (frame.stock_status == (frame.stock_qty < frame.minimum_stock).map({True: "LOW_STOCK", False: "AVAILABLE"})).all()
    elif entity == "dealer":
        assert set(frame.status) <= {"ACTIVE", "INACTIVE"}
    before = output.read_bytes()
    t.cleanup(source, entity, metadata, "test-run", batch)
    assert not Path(metadata["input_path"]).exists()
    assert not Path(metadata["work_path"]).exists()
    assert not Path(metadata["work_path"]).parent.exists()
    assert t.inspect_data(source, entity, batch)["status"] == "NO_DATA"
    assert output.read_bytes() == before


def test_normalization_and_deduplication():
    frame = datasets()["customer"].iloc[:1]
    frame = pd.concat([frame, frame])
    frame.columns = [c.replace("_", " ").upper() for c in frame.columns]
    result = t.transform_frame(frame, "motorkux", "customer")
    assert len(result) == 1
    assert result.customer_name.iloc[0] == "CUSTOMER DUMMY 1"


def test_transformation_error_retains_staging(tmp_path):
    generate("transformation_error", root=tmp_path)
    path = tmp_path / "staging/motorkux/sales.csv"
    before = path.read_bytes()
    with pytest.raises(ValueError):
        process(tmp_path, entity="sales")
    assert path.read_bytes() == before
    assert not (tmp_path / "l1/motorkux/sales.csv").exists()


def test_failed_write_preserves_staging_and_existing_l1(batch, monkeypatch):
    metadata = process(batch)
    output = Path(metadata["output_path"])
    before = output.read_bytes()
    monkeypatch.setattr(t.os, "replace", Mock(side_effect=PermissionError("read-only output")))
    with pytest.raises(PermissionError):
        t.save_to_l1("motorkux", "customer", metadata, "test-run", batch)
    assert output.read_bytes() == before
    assert Path(metadata["input_path"]).exists()
    assert not list(output.parent.glob("*.tmp"))


def test_changed_staging_never_deleted(batch):
    metadata = process(batch)
    path = Path(metadata["input_path"])
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(RuntimeError, match="Staging changed"):
        t.cleanup("motorkux", "customer", metadata, "test-run", batch)
    assert path.exists()
    assert (batch / "staging/motorkux/sales.csv").exists()


def test_changed_between_check_and_transform(batch):
    metadata = t.inspect_data("motorkux", "customer", batch)
    path = Path(metadata["input_path"])
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(RuntimeError):
        t.transform("motorkux", "customer", metadata, "test-run", batch)


def test_cleanup_requires_saved_output_and_safe_path(batch):
    metadata = process(batch)
    with pytest.raises(ValueError):
        t.cleanup("motorkux", "customer", {**metadata, "saved": False}, "test-run", batch)
    with pytest.raises(ValueError):
        t.cleanup("motorkux", "customer", {**metadata, "work_path": str(batch / "other.csv")}, "test-run", batch)
    assert Path(metadata["input_path"]).exists()


def test_l1_validation_blocks_cleanup(batch):
    metadata = process(batch)
    Path(metadata["output_path"]).write_text("wrong\n1\n")
    with pytest.raises(ValueError):
        t.cleanup("motorkux", "customer", metadata, "test-run", batch)
    assert Path(metadata["input_path"]).exists()


def test_generator_reproducibility_reset_and_references(batch):
    path = batch / "staging/motorkux/customer.csv"
    original = path.read_bytes()
    with pytest.raises(FileExistsError):
        generate("all_empty", root=batch)
    extra = path.parent / "unrelated.txt"
    extra.write_text("keep")
    generate(reset=True, root=batch)
    assert path.read_bytes() == original
    assert extra.read_text() == "keep"
    frames = datasets()
    assert set(frames["sales"].customer_id) <= set(frames["customer"].customer_id)
    assert set(frames["sales"].vehicle_id) <= set(frames["vehicle"].vehicle_id)
    assert set(frames["inventory"].dealer_id) <= set(frames["dealer"].dealer_id)
    assert set(frames["transaction"].customer_id) <= set(frames["customer"].customer_id)


@pytest.mark.parametrize("raw", [b"wrong\n", b" \n", b"customer_id,customer_id\n", b"\xff\xfe"])
def test_invalid_headers_and_encoding(raw):
    with pytest.raises((ValueError, UnicodeError)):
        t.parse_csv(raw, "customer")
