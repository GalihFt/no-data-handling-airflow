"""Cek CSV staging, simpan hasil JSON, dan pilih cabang DAG."""
import json
import logging
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from scripts.transformation import entity_path, read_staging, validate_staging

LOG = logging.getLogger(__name__)
IDENTITY_FIELDS = ("dag_id", "run_id", "source", "entity", "attempt_id")
MAX_RESULT_BYTES = 64 * 1024


def prepare_check(source, entity, run_id, dag_id="poc_no_data_handling"):
    """TAHAP 1: identitas dan alamat hasil; belum membaca staging."""
    identity = {"dag_id": dag_id, "run_id": run_id, "source": source,
                "entity": entity, "attempt_id": uuid4().hex}
    return {**identity, "result_file": result_file(identity)}


def run_checker(prepared, server_root):
    """Baca CSV staging, validasi, lalu tulis status checker ke JSON."""
    output = result_path(server_root, prepared)
    try:
        source = prepared["source"]
        entity = prepared["entity"]
        run_id = prepared["run_id"]
        # File yang dicek: staging/<source>/<entity>.csv
        path = entity_path(server_root, "staging", source, entity)
        raw = read_staging(path)

        # Cek struktur CSV, kolom wajib, dan jumlah field di setiap baris.
        metadata = validate_staging(path, raw, source, entity, run_id)

        if metadata["input_rows"] == 0:
            status = "NO_DATA"
        else:
            status = "NEW_DATA"
    except Exception as error:
        LOG.exception("[2 CHECKER] Failed to inspect source")
        try:
            write_result(output, prepared, "ERROR", "Source check failed; see server logs",
                         error_type=type(error).__name__)
        except Exception:
            LOG.exception("Could not save error history")
        raise
    # Satu file hasil per entity. Pembaca mencocokkan run ID dan attempt ID.
    write_result(output, prepared, status, metadata["reason"], metadata)
    LOG.info("[2 CHECKER] status=%s history=%s", status, output)


def read_result(root, prepared):
    """Baca JSON lokal dan validasi identitas pengecekan."""
    path = result_path(root, prepared)
    with path.open("rb") as result_file:
        raw = result_file.read(MAX_RESULT_BYTES + 1)
    if len(raw) > MAX_RESULT_BYTES:
        raise ValueError("Result exceeds metadata limit")
    return validate_result(raw.decode("utf-8"), prepared)


def choose_branch(result, group_id):
    """Pilih task berikutnya berdasarkan status checker."""
    if result["status"] == "NEW_DATA":
        return f"{group_id}.transform"
    if result["status"] == "NO_DATA":
        return f"{group_id}.no_data"
    raise ValueError("Unexpected check status")


# Helper untuk lokasi file dan format JSON.
def result_file(identity):
    for key in ("source", "entity"):
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", identity[key]):
            raise ValueError(f"Invalid {key}")
    return f"{identity['source']}_{identity['entity']}.json"


def result_path(server_root, prepared):
    if not re.fullmatch(r"[a-f0-9]{32}", prepared["attempt_id"]):
        raise ValueError("Invalid attempt ID")
    expected = result_file(prepared)
    if prepared["result_file"] != expected:
        raise ValueError("Invalid result path for identity")
    base = Path(server_root).resolve() / "working" / "checks"
    path = base / expected
    if path.resolve() != path:
        raise ValueError("Unsafe result path")
    return path


def write_result(path, prepared, status, reason, metadata=None, **extra):
    result = {"schema_version": 1,
              **{key: prepared[key] for key in IDENTITY_FIELDS},
              "checked_at": datetime.now(timezone.utc).isoformat(),
              "status": status, "reason": reason, "metadata": metadata or {}, **extra}
    path.parent.mkdir(parents=True, exist_ok=True)
    # Timpa hanya file entity sendiri; run/attempt diverifikasi oleh pembaca.
    serialized = json.dumps(result, indent=2)
    if len(serialized.encode("utf-8")) > MAX_RESULT_BYTES:
        raise ValueError("Result exceeds 64 KiB limit; previous result retained")
    handle, temporary = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(serialized)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def validate_result(raw, prepared):
    """Validasi isi JSON hasil checker."""
    if len(raw.encode("utf-8")) > MAX_RESULT_BYTES:
        raise ValueError("Result exceeds metadata limit")
    result = json.loads(raw)
    if not isinstance(result, dict) or type(result.get("schema_version")) is not int or result["schema_version"] != 1:
        raise ValueError("Invalid checker schema")
    for key in IDENTITY_FIELDS:
        if result.get(key) != prepared[key]:
            raise ValueError(f"Checker identity mismatch: {key}")
    if result.get("status") not in ("NEW_DATA", "NO_DATA"):
        raise ValueError(f"Checker status is not successful: {result.get('status')}")
    if not isinstance(result.get("reason"), str) or not result["reason"].strip():
        raise ValueError("Missing check reason")
    if datetime.fromisoformat(result["checked_at"]).tzinfo is None:
        raise ValueError("checked_at requires timezone")
    metadata = result.get("metadata")
    if not isinstance(metadata, dict) or type(metadata.get("input_rows")) is not int:
        raise ValueError("Invalid CSV checker metadata")
    if metadata["input_rows"] < 0:
        raise ValueError("Invalid row count")
    if result["status"] == "NEW_DATA" and (metadata["input_rows"] == 0 or "fingerprint" not in metadata):
        raise ValueError("NEW_DATA requires records and snapshot")
    if result["status"] == "NO_DATA" and metadata["input_rows"] != 0:
        raise ValueError("NO_DATA cannot contain records")
    return result
