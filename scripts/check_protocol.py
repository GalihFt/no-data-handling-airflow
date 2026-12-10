"""Kontrak JSON checker; tidak tergantung Airflow atau format input."""
import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

IDENTITY_FIELDS = ("dag_id", "run_id", "source", "entity", "attempt_id")


def run_folder(run_id, dag_id="poc_no_data_handling"):
    readable = re.sub(r"[^A-Za-z0-9_-]+", "_", run_id).strip("_")[:70] or "run"
    key = hashlib.sha256(json.dumps([dag_id, run_id]).encode()).hexdigest()[:12]
    return f"{readable}_{key}"


def result_file(identity):
    for key in ("source", "entity"):
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", identity[key]):
            raise ValueError(f"Invalid {key}")
    return f"{identity['source']}_{identity['entity']}.json"


def prepare_check(source, entity, run_id, dag_id="poc_no_data_handling"):
    """TAHAP 1: identitas dan alamat hasil; belum membaca staging."""
    identity = {"dag_id": dag_id, "run_id": run_id, "source": source,
                "entity": entity, "attempt_id": uuid4().hex}
    return {**identity, "result_file": result_file(identity)}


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
    atomic_write(path, result)


def atomic_write(path, document):
    serialized = json.dumps(document, indent=2)
    if len(serialized.encode("utf-8")) > 65536:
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
    """TAHAP 4: JSON hilang/rusak/hasil lama bukan NO_DATA."""
    if len(raw.encode("utf-8")) > 65536:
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


def choose_branch(result, group_id):
    """TAHAP 5: hanya memutuskan cabang; tidak SSH atau membaca CSV."""
    if result["status"] == "NEW_DATA":
        return f"{group_id}.transform"
    if result["status"] == "NO_DATA":
        return f"{group_id}.no_data"
    raise ValueError("Unexpected check status")
