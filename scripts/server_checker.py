"""TAHAP 2 — checker yang berada di server sumber, bukan di task branching."""
import argparse
import json
import logging
import os
from pathlib import Path

from scripts.check_protocol import result_path, write_result
from scripts.transformation import inspect_data

LOG = logging.getLogger(__name__)


def run_checker(prepared, server_root):
    output = result_path(server_root, prepared)
    # Prepare ulang sebelum rerun checker. Jangan menimpa history attempt lama.
    if output.exists():
        raise FileExistsError("Attempt already has history; rerun prepare_check and its downstream tasks")
    try:
        metadata = inspect_data(prepared["source"], prepared["entity"],
                                root=server_root, run_id=prepared["run_id"])
        status = "NEW_DATA" if metadata["status"] == "AVAILABLE" else "NO_DATA"
    except Exception as error:
        LOG.exception("[2 SERVER CHECKER] Failed to inspect source")
        try:
            write_result(output, prepared, "ERROR", "Source check failed; see server logs",
                         error_type=type(error).__name__)
        except Exception:
            LOG.exception("Could not save error history")
        raise
    write_result(output, prepared, status, metadata["reason"], metadata)
    LOG.info("[2 SERVER CHECKER] status=%s history=%s", status, output)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--prepared-json", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    server_root = Path(os.environ["POC_SERVER_ROOT"])
    run_checker(json.loads(args.prepared_json), server_root)


if __name__ == "__main__":
    main()
