"""Demo lima tahap tanpa Docker/Airflow; staging demo terpisah dari staging utama."""
import argparse
import logging
import threading
from uuid import uuid4

from scripts.check_protocol import prepare_check, validate_result, choose_branch
from simulation.generate_dummy_data import generate, SCENARIOS
from simulation.remote_client import RemoteClient
from simulation.server import make_server
from scripts.transformation import ROOT, SOURCES

LOG = logging.getLogger(__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, default="all_data")
    args = parser.parse_args()
    root = ROOT / "working" / "demo-server" / uuid4().hex
    generate(args.scenario, root=root)
    server = make_server("127.0.0.1", 0, root)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = RemoteClient(f"http://127.0.0.1:{server.server_port}")
    failures = []
    try:
        for source, entities in SOURCES.items():
            for entity in entities:
                try:
                    prepared = prepare_check(source, entity, "local-demo")
                    LOG.info("[1 PREPARE] %s", prepared)
                    LOG.info("[2 CHECKER] scripts/server_checker.py ada di server simulasi")
                    LOG.info("[3 RUN SERVER] kirim command melalui adapter pengganti SSH")
                    client.command("run_checker", {"prepared": prepared})
                    LOG.info("[4 READ + VALIDATE] baca JSON dari server")
                    response = client.command("read_result", {"prepared": prepared})
                    result = validate_result(response["raw_json"], prepared)
                    LOG.info("[5 BRANCH] %s", choose_branch(result, f"{source}.{entity}"))
                    if result["status"] == "NO_DATA":
                        continue
                    metadata = result["metadata"]
                    for action in ("transform", "save_to_l1", "cleanup"):
                        metadata = client.command(action, {"source": source, "entity": entity,
                            "run_id": "local-demo", "metadata": metadata})
                except Exception:
                    LOG.exception("Entity failed: %s.%s", source, entity)
                    failures.append(f"{source}.{entity}")
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
    LOG.info("History dan L1 demo dipertahankan di %s", root)
    LOG.info("Ini integration simulasi HTTP/proses; BUKAN eksekusi DAG Airflow.")
    if failures:
        raise SystemExit(f"Failed entities: {failures}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    main()
