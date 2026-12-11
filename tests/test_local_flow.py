"""Pengujian alur checker dan pemrosesan CSV lokal."""
import csv
import json
from concurrent.futures import ThreadPoolExecutor

import pytest

from scripts.server_checker import choose_branch, prepare_check, read_result, result_path, run_checker, validate_result
from scripts.transformation import SOURCES, cleanup, save_to_l1, transform
from simulation.generate_dummy_data import generate


@pytest.mark.parametrize("scenario,status", [("all_data", "NEW_DATA"),
    ("all_empty", "NO_DATA"), ("partial_data", "NO_DATA"),
    ("header_only", "NO_DATA"), ("zero_byte", "NO_DATA")])
def test_server_checker_scenarios(tmp_path, scenario, status):
    root = tmp_path
    generate(scenario, root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    run_checker(prepared, root)
    result = read_result(root, prepared)
    assert result["status"] == status
    expected = "transform" if status == "NEW_DATA" else "no_data"
    assert choose_branch(result, "motorkux.customer") == f"motorkux.customer.{expected}"


def test_processing_and_rerun_preserve_l1(tmp_path):
    root = tmp_path
    generate(root=root)
    prepared = prepare_check("motorkux", "sales", "run")
    run_checker(prepared, root)
    metadata = read_result(root, prepared)["metadata"]
    transformed = transform("motorkux", "sales", metadata, "run", root=root)
    saved = save_to_l1("motorkux", "sales", transformed, "run", root=root)
    cleanup("motorkux", "sales", saved, "run", root=root)
    output = root / "l1/motorkux/sales.csv"
    before = output.read_bytes()
    assert not (root / "staging/motorkux/sales.csv").exists()
    rerun = prepare_check("motorkux", "sales", "run-2")
    run_checker(rerun, root)
    assert read_result(root, rerun)["status"] == "NO_DATA"
    assert output.read_bytes() == before
    assert result_path(root, prepared).exists()
    assert result_path(root, rerun) == result_path(root, prepared)
    with pytest.raises(ValueError, match="run_id"):
        read_result(root, prepared)


@pytest.mark.parametrize("scenario,entity,error_type", [
    ("corrupt_data", "sales", csv.Error), ("invalid_schema", "customer", ValueError),
])
def test_checker_error_is_failure_and_has_history(tmp_path, scenario, entity, error_type):
    root = tmp_path
    generate(scenario, root=root)
    prepared = prepare_check("motorkux", entity, "run")
    with pytest.raises(error_type):
        run_checker(prepared, root)
    assert json.loads(result_path(root, prepared).read_text())["status"] == "ERROR"
    assert (root / f"staging/motorkux/{entity}.csv").exists()


def test_missing_corrupt_empty_and_old_json_fail(tmp_path):
    root = tmp_path
    generate(root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    with pytest.raises(FileNotFoundError):
        read_result(root, prepared)
    run_checker(prepared, root)
    path = result_path(root, prepared)
    original = path.read_text()
    next_attempt = prepare_check("motorkux", "customer", "run")
    with pytest.raises(ValueError, match="attempt_id"):
        validate_result(original, next_attempt)
    for raw in ("", "not-json", "[]"):
        path.write_text(raw)
        with pytest.raises(ValueError):
            read_result(root, prepared)


def test_latest_entity_result_overwrites_and_old_attempt_is_rejected(tmp_path):
    generate(root=tmp_path)
    first = prepare_check("motorkux", "customer", "run")
    run_checker(first, tmp_path)
    path = result_path(tmp_path, first)
    second = prepare_check("motorkux", "customer", "run")
    run_checker(second, tmp_path)
    assert result_path(tmp_path, second) == path
    assert validate_result(path.read_text(), second)["attempt_id"] == second["attempt_id"]
    with pytest.raises(ValueError, match="attempt_id"):
        validate_result(path.read_text(), first)


def test_entity_path_is_readable_and_safe(tmp_path):
    prepared = prepare_check("motorkux", "customer", "run")
    assert result_path(tmp_path, prepared) == tmp_path / "working/checks/motorkux_customer.json"
    with pytest.raises(ValueError, match="Invalid result path"):
        result_path(tmp_path, {**prepared, "result_file": "../outside.json"})
    with pytest.raises(ValueError, match="Invalid source"):
        prepare_check("../outside", "customer", "run")


def test_server_missing_directory_is_failure(tmp_path):
    root = tmp_path
    prepared = prepare_check("motorkux", "customer", "run")
    with pytest.raises(FileNotFoundError):
        run_checker(prepared, root)
    assert json.loads(result_path(root, prepared).read_text())["status"] == "ERROR"


def test_transform_error_preserves_input(tmp_path):
    root = tmp_path
    generate("transformation_error", root=root)
    prepared = prepare_check("motorkux", "sales", "run")
    run_checker(prepared, root)
    with pytest.raises(ValueError):
        transform("motorkux", "sales", read_result(root, prepared)["metadata"], "run", root=root)
    assert (root / "staging/motorkux/sales.csv").exists()


def test_save_failure_retains_staging(tmp_path):
    root = tmp_path
    generate(root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    run_checker(prepared, root)
    metadata = read_result(root, prepared)["metadata"]
    transformed = transform("motorkux", "customer", metadata, "run", root=root)
    # Dedicated fixture: a directory at the output file path makes replace fail.
    (root / "l1/motorkux/customer.csv").mkdir(parents=True)
    with pytest.raises(OSError):
        save_to_l1("motorkux", "customer", transformed, "run", root=root)
    assert (root / "staging/motorkux/customer.csv").exists()


def test_cleanup_rejects_changed_staging(tmp_path):
    root = tmp_path
    generate(root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    run_checker(prepared, root)
    metadata = read_result(root, prepared)["metadata"]
    transformed = transform("motorkux", "customer", metadata, "run", root=root)
    saved = save_to_l1("motorkux", "customer", transformed, "run", root=root)
    path = root / "staging/motorkux/customer.csv"
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(RuntimeError, match="Staging changed"):
        cleanup("motorkux", "customer", saved, "run", root=root)
    assert path.exists()
    assert (root / "l1/motorkux/customer.csv").exists()


def test_parallel_entities_have_separate_files_and_retry_only_overwrites_own(tmp_path):
    root = tmp_path
    generate(root=root)
    identities = [prepare_check(source, entity, "run")
                  for source, entities in SOURCES.items() for entity in entities]
    with ThreadPoolExecutor(max_workers=6) as executor:
        for future in [executor.submit(run_checker, identity, root) for identity in identities]:
            future.result()
    assert len(list((root / "working/checks").glob("*.json"))) == 6
    before = {identity["entity"]: result_path(root, identity).read_bytes() for identity in identities}
    for identity in identities:
        assert read_result(root, identity)["status"] == "NEW_DATA"
    retry = prepare_check("motorkux", "customer", "run")
    run_checker(retry, root)
    assert read_result(root, retry)["attempt_id"] == retry["attempt_id"]
    with pytest.raises(ValueError, match="attempt_id"):
        read_result(root, identities[0])
    for identity in identities[1:]:
        assert result_path(root, identity).read_bytes() == before[identity["entity"]]
    assert len(list((root / "working/checks").glob("*.json"))) == 6
