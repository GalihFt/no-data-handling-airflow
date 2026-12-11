"""Small, explicit CSV operations. All errors other than absent data propagate."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

LOG = logging.getLogger(__name__)
ROOT = Path(os.environ.get("POC_ROOT", Path(__file__).resolve().parents[1]))
SCHEMAS = {
    "customer": "customer_id customer_name email phone_number city registration_date".split(),
    "sales": "sales_id customer_id vehicle_id dealer_id sales_date quantity unit_price".split(),
    "vehicle": "vehicle_id vehicle_name vehicle_type brand production_year price".split(),
    "dealer": "dealer_id dealer_name city province status".split(),
    "inventory": "inventory_id dealer_id vehicle_id snapshot_date stock_qty minimum_stock".split(),
    "transaction": "transaction_id dealer_id customer_id transaction_date transaction_type amount".split(),
}
SOURCES = {"motorkux": ("customer", "sales", "vehicle"),
           "astranet": ("dealer", "inventory", "transaction")}


def log_event(run_id, source, entity, **fields):
    LOG.info("run_id=%s source=%s entity=%s %s", run_id, source, entity,
             " ".join(f"{key}={value!r}" for key, value in fields.items()))


def entity_path(root, area, source, entity):
    if source not in SOURCES or entity not in SOURCES[source]:
        raise ValueError(f"Unknown entity: {source}.{entity}")
    base = (Path(root) / area / source).resolve()
    expected = Path(root).resolve() / area / source
    if base != expected or base.is_symlink():
        raise ValueError("Source directory must not escape project or be a symlink")
    path = base / f"{entity}.csv"
    if path.is_symlink() or path.resolve() != path:
        raise ValueError(f"Unsafe path: {path}")
    return path


def normalize_columns(columns):
    normalized = [re.sub(r"[^a-z0-9]+", "_", str(c).strip().lower()).strip("_") for c in columns]
    if len(set(normalized)) != len(normalized):
        raise ValueError("Duplicate normalized column names")
    return normalized


def parse_csv(raw, entity):
    # csv strict mode catches broken quotes; row-width checking catches records
    # that pandas can otherwise silently interpret as an index or missing cells.
    text = raw.decode("utf-8-sig")
    records = list(csv.reader(io.StringIO(text, newline=""), strict=True))
    records = [r for r in records if r]
    if not records:
        raise ValueError("Non-zero-byte CSV has no valid header")
    columns = normalize_columns(records[0])
    missing = set(SCHEMAS[entity]) - set(columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")
    if any(len(row) != len(columns) for row in records[1:]):
        raise ValueError("Corrupt CSV: inconsistent field count")
    frame = pd.read_csv(io.BytesIO(raw), dtype=str, keep_default_na=False)
    frame.columns = columns
    return frame


def fingerprint(path):
    stat = path.stat()
    return {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "size": stat.st_size, "mtime_ns": stat.st_mtime_ns,
            "inode": stat.st_ino}


def read_staging(path):
    # Enumerating is deliberate: an inaccessible directory is an error even if
    # the individual entity file does not exist.
    list(path.parent.iterdir())
    try:
        return path.read_bytes()
    except FileNotFoundError:
        if not path.parent.is_dir():
            raise
        return None


def validate_staging(path, raw, source, entity, run_id):
    if raw is None:
        result = {"status": "NO_DATA", "reason": "Staging file not found", "input_rows": 0}
    else:
        snapshot = fingerprint(path)
        if snapshot["sha256"] != hashlib.sha256(raw).hexdigest():
            raise RuntimeError("Staging changed while checking data")
        frame = parse_csv(raw, entity) if raw else None
        rows = len(frame) if frame is not None else 0
        result = {"status": "AVAILABLE" if rows else "NO_DATA", "input_rows": rows,
                  "reason": "Data available" if rows else ("Header only" if raw else "Zero byte"),
                  "fingerprint": snapshot}
    result["input_path"] = str(path)
    log_event(run_id, source, entity, **result)
    return result


def inspect_data(source, entity, root=ROOT, run_id="local"):
    path = entity_path(root, "staging", source, entity)
    return validate_staging(path, read_staging(path), source, entity, run_id)


def transform_frame(frame, source, entity):
    frame = frame.copy()
    frame.columns = normalize_columns(frame.columns)
    for col in frame.select_dtypes(include=["object", "string"]):
        frame[col] = frame[col].str.strip()
    frame = frame.drop_duplicates().copy()
    uppercase = {"customer": ["customer_name"], "vehicle": ["vehicle_name", "brand"],
                 "dealer": ["dealer_name", "status"], "transaction": ["transaction_type"]}
    for col in uppercase.get(entity, []):
        frame[col] = frame[col].str.upper()
    if entity == "customer":
        frame["email"] = frame["email"].str.lower()
    if entity == "dealer":
        frame["status"] = frame["status"].replace({"AKTIF": "ACTIVE", "NONAKTIF": "INACTIVE"})
        if not frame["status"].isin(["ACTIVE", "INACTIVE"]).all():
            raise ValueError("Unknown dealer status")
    numeric = {"sales": ["quantity", "unit_price"], "inventory": ["stock_qty", "minimum_stock"],
               "transaction": ["amount"], "vehicle": ["price", "production_year"]}
    for col in numeric.get(entity, []):
        frame[col] = pd.to_numeric(frame[col], errors="raise")
        if frame[col].isna().any() or frame[col].isin([float("inf"), float("-inf")]).any():
            raise ValueError(f"Invalid numeric values in {col}")
    if entity == "sales":
        frame["total_amount"] = frame["quantity"] * frame["unit_price"]
    if entity == "inventory":
        frame["stock_status"] = (frame["stock_qty"] < frame["minimum_stock"]).map(
            {True: "LOW_STOCK", False: "AVAILABLE"})
    frame["processed_at"] = datetime.now(timezone.utc).isoformat()
    frame["source_system"] = source
    return frame


def work_directory(root, run_id, source, entity):
    base = Path(root).resolve() / "working" / "temp"
    readable_run_id = re.sub(r"[^A-Za-z0-9_-]+", "_", run_id).strip("_")[:70] or "run"
    run_key = hashlib.sha256(json.dumps(["poc_no_data_handling", run_id]).encode()).hexdigest()[:12]
    path = base / f"{readable_run_id}_{run_key}" / source / entity
    if path.resolve() != path:
        raise ValueError("Unsafe working directory")
    return path


def transform(source, entity, metadata, run_id, root=ROOT):
    path = entity_path(root, "staging", source, entity)
    raw = path.read_bytes()
    if fingerprint(path) != metadata["fingerprint"] or hashlib.sha256(raw).hexdigest() != metadata["fingerprint"]["sha256"]:
        raise RuntimeError("Staging changed after checking")
    frame = transform_frame(parse_csv(raw, entity), source, entity)
    directory = work_directory(root, run_id, source, entity)
    directory.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(suffix=".csv", dir=directory)
    os.close(handle)
    frame.to_csv(temporary, index=False)
    result = {**metadata, "work_path": temporary, "output_rows": len(frame),
              "columns": list(frame.columns)}
    log_event(run_id, source, entity, transformation="SUCCESS", input_rows=metadata["input_rows"],
              output_rows=len(frame), output_path=temporary)
    return result


def validate_output(path, metadata, entity):
    frame = parse_csv(path.read_bytes(), entity)
    if len(frame) != metadata["output_rows"] or list(frame.columns) != metadata["columns"]:
        raise ValueError("Output row count or schema mismatch")


def save_to_l1(source, entity, metadata, run_id, root=ROOT):
    output = entity_path(root, "l1", source, entity)
    output.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(prefix=f".{entity}-", suffix=".tmp", dir=output.parent)
    os.close(handle)
    temporary = Path(temporary)
    try:
        with temporary.open("wb") as stream:
            stream.write(Path(metadata["work_path"]).read_bytes())
            stream.flush()
            os.fsync(stream.fileno())
        validate_output(temporary, metadata, entity)
        os.replace(temporary, output)
        validate_output(output, metadata, entity)
    finally:
        temporary.unlink(missing_ok=True)
    result = {**metadata, "output_path": str(output), "output_fingerprint": fingerprint(output), "saved": True}
    log_event(run_id, source, entity, output_path=str(output), output_rows=metadata["output_rows"], l1_status="SUCCESS")
    return result


def cleanup(source, entity, metadata, run_id, root=ROOT):
    path = entity_path(root, "staging", source, entity)
    output = entity_path(root, "l1", source, entity)
    if not metadata.get("saved") or str(output) != metadata["output_path"]:
        raise ValueError("Cleanup requires successful L1 save")
    validate_output(output, metadata, entity)
    if fingerprint(output) != metadata["output_fingerprint"]:
        raise RuntimeError("L1 changed before cleanup")
    temporary = Path(metadata["work_path"])
    directory = work_directory(root, run_id, source, entity)
    if temporary.is_symlink() or temporary.resolve().parent != directory:
        raise ValueError("Unsafe temporary file")
    if str(path) != metadata["input_path"] or fingerprint(path) != metadata["fingerprint"]:
        raise RuntimeError("Staging changed before cleanup; retained for investigation")
    path.unlink()
    temporary.unlink()
    # Prune hanya direktori kosong; file milik proses lain tidak pernah dihapus.
    base = Path(root).resolve() / "working" / "temp"
    current = directory
    while current != base:
        try:
            current.rmdir()
        except OSError:
            break
        current = current.parent
    log_event(run_id, source, entity, input_path=str(path), output_path=str(output), cleanup="SUCCESS")
