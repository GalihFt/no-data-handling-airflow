"""Integration lokal server HTTP + proses checker/worker, bukan DAG scheduler."""
import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from scripts.check_protocol import prepare_check, result_path, validate_result, choose_branch
from simulation.generate_dummy_data import generate
from simulation.remote_client import RemoteClient
from scripts.server_checker import run_checker
from simulation.server import make_server


@pytest.fixture
def remote(tmp_path):
    server = make_server("127.0.0.1", 0, tmp_path)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    yield RemoteClient(f"http://127.0.0.1:{server.server_port}"), tmp_path
    server.shutdown()
    server.server_close()
    thread.join()


def read(client, prepared):
    return validate_result(client.command("read_result", {"prepared": prepared})["raw_json"], prepared)


@pytest.mark.parametrize("scenario,status", [("all_data", "NEW_DATA"),
    ("all_empty", "NO_DATA"), ("partial_data", "NO_DATA"),
    ("header_only", "NO_DATA"), ("zero_byte", "NO_DATA")])
def test_server_checker_scenarios(remote, scenario, status):
    client, root = remote
    generate(scenario, root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    client.command("run_checker", {"prepared": prepared})
    result = read(client, prepared)
    assert result["status"] == status
    expected = "transform" if status == "NEW_DATA" else "no_data"
    assert choose_branch(result, "motorkux.customer") == f"motorkux.customer.{expected}"


def test_remote_processing_and_rerun_preserve_l1(remote):
    client, root = remote
    generate(root=root)
    prepared = prepare_check("motorkux", "sales", "run")
    client.command("run_checker", {"prepared": prepared})
    metadata = read(client, prepared)["metadata"]
    for action in ("transform", "save_to_l1", "cleanup"):
        metadata = client.command(action, {"source": "motorkux", "entity": "sales",
            "metadata": metadata, "run_id": "run"})
    output = root / "l1/motorkux/sales.csv"
    before = output.read_bytes()
    assert not (root / "staging/motorkux/sales.csv").exists()
    rerun = prepare_check("motorkux", "sales", "run-2")
    client.command("run_checker", {"prepared": rerun})
    assert read(client, rerun)["status"] == "NO_DATA"
    assert output.read_bytes() == before
    assert result_path(root, prepared).exists()
    assert result_path(root, rerun) == result_path(root, prepared)
    with pytest.raises(ValueError, match="run_id"):
        read(client, prepared)


@pytest.mark.parametrize("scenario,entity", [("corrupt_data", "sales"), ("invalid_schema", "customer")])
def test_checker_error_is_failure_and_has_history(remote, scenario, entity):
    client, root = remote
    generate(scenario, root=root)
    prepared = prepare_check("motorkux", entity, "run")
    with pytest.raises(RuntimeError, match="Remote run_checker failed"):
        client.command("run_checker", {"prepared": prepared})
    assert json.loads(result_path(root, prepared).read_text())["status"] == "ERROR"
    assert (root / f"staging/motorkux/{entity}.csv").exists()


def test_missing_corrupt_empty_and_old_json_fail(remote):
    client, root = remote
    generate(root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    with pytest.raises(RuntimeError):
        read(client, prepared)
    client.command("run_checker", {"prepared": prepared})
    path = result_path(root, prepared)
    original = path.read_text()
    next_attempt = prepare_check("motorkux", "customer", "run")
    with pytest.raises(ValueError, match="attempt_id"):
        validate_result(original, next_attempt)
    for raw in ("", "not-json", "[]"):
        path.write_text(raw)
        with pytest.raises(ValueError):
            read(client, prepared)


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


def test_server_missing_directory_is_failure(remote):
    client, root = remote
    prepared = prepare_check("motorkux", "customer", "run")
    with pytest.raises(RuntimeError):
        client.command("run_checker", {"prepared": prepared})
    assert json.loads(result_path(root, prepared).read_text())["status"] == "ERROR"


def test_remote_transform_error_preserves_input(remote):
    client, root = remote
    generate("transformation_error", root=root)
    prepared = prepare_check("motorkux", "sales", "run")
    client.command("run_checker", {"prepared": prepared})
    with pytest.raises(RuntimeError):
        client.command("transform", {"source": "motorkux", "entity": "sales",
            "metadata": read(client, prepared)["metadata"], "run_id": "run"})
    assert (root / "staging/motorkux/sales.csv").exists()


def test_remote_save_failure_retains_staging(remote):
    client, root = remote
    generate(root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    client.command("run_checker", {"prepared": prepared})
    payload = {"source": "motorkux", "entity": "customer", "run_id": "run",
               "metadata": read(client, prepared)["metadata"]}
    payload["metadata"] = client.command("transform", payload)
    # Dedicated fixture: a directory at the output file path makes replace fail.
    (root / "l1/motorkux/customer.csv").mkdir(parents=True)
    with pytest.raises(RuntimeError):
        client.command("save_to_l1", payload)
    assert (root / "staging/motorkux/customer.csv").exists()


def test_remote_cleanup_rejects_changed_staging(remote):
    client, root = remote
    generate(root=root)
    prepared = prepare_check("motorkux", "customer", "run")
    client.command("run_checker", {"prepared": prepared})
    payload = {"source": "motorkux", "entity": "customer", "run_id": "run",
               "metadata": read(client, prepared)["metadata"]}
    payload["metadata"] = client.command("transform", payload)
    payload["metadata"] = client.command("save_to_l1", payload)
    path = root / "staging/motorkux/customer.csv"
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(RuntimeError, match="Staging changed"):
        client.command("cleanup", payload)
    assert path.exists()
    assert (root / "l1/motorkux/customer.csv").exists()


def test_parallel_entities_have_separate_files_and_retry_only_overwrites_own(remote):
    client, root = remote
    generate(root=root)
    identities = [prepare_check(source, entity, "run")
                  for source, entities in {"motorkux": ["customer", "sales", "vehicle"],
                    "astranet": ["dealer", "inventory", "transaction"]}.items() for entity in entities]
    with ThreadPoolExecutor(max_workers=6) as executor:
        assert len(list(executor.map(lambda identity: client.command("run_checker", {"prepared": identity}), identities))) == 6
    assert len(list((root / "working/checks").glob("*.json"))) == 6
    before = {identity["entity"]: result_path(root, identity).read_bytes() for identity in identities}
    for identity in identities:
        assert read(client, identity)["status"] == "NEW_DATA"
    retry = prepare_check("motorkux", "customer", "run")
    client.command("run_checker", {"prepared": retry})
    assert read(client, retry)["attempt_id"] == retry["attempt_id"]
    with pytest.raises(ValueError, match="attempt_id"):
        read(client, identities[0])
    for identity in identities[1:]:
        assert result_path(root, identity).read_bytes() == before[identity["entity"]]
    assert len(list((root / "working/checks").glob("*.json"))) == 6
