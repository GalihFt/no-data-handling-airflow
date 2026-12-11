"""Demo baca CSV, branching, dan pemrosesan lokal tanpa scheduler Airflow."""
import argparse
import logging
from uuid import uuid4

from scripts.server_checker import choose_branch, prepare_check, read_result, run_checker
from scripts.transformation import ROOT, SOURCES, cleanup, save_to_l1, transform
from simulation.generate_dummy_data import SCENARIOS, generate

LOG = logging.getLogger(__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, default="all_data")
    args = parser.parse_args()
    root = ROOT / "simulation" / "output" / uuid4().hex
    generate(args.scenario, root=root)
    run_id = "local-demo"
    failures = []

    for source, entities in SOURCES.items():
        for entity in entities:
            try:
                prepared = prepare_check(source, entity, run_id)
                LOG.info("[1 PREPARE] %s", prepared)
                run_checker(prepared, root)
                result = read_result(root, prepared)
                LOG.info("[3 READ + VALIDATE] status=%s", result["status"])
                LOG.info("[4 BRANCH] %s", choose_branch(result, f"{source}.{entity}"))
                if result["status"] == "NO_DATA":
                    continue

                transformed = transform(source, entity, result["metadata"], run_id, root=root)
                saved = save_to_l1(source, entity, transformed, run_id, root=root)
                cleanup(source, entity, saved, run_id, root=root)
            except Exception:
                LOG.exception("Entity failed: %s.%s", source, entity)
                failures.append(f"{source}.{entity}")

    LOG.info("History dan L1 demo tersedia di %s", root)
    if failures:
        raise SystemExit(f"Failed entities: {failures}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    main()
