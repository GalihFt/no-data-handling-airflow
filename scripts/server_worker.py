"""Pemrosesan terpisah dari check/skip, dijalankan di server pemilik staging."""
import argparse
import json
import logging
import os
import sys
from pathlib import Path

from scripts.transformation import transform, save_to_l1, cleanup


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["transform", "save_to_l1", "cleanup"])
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    payload = json.load(sys.stdin)
    operations = {"transform": transform, "save_to_l1": save_to_l1, "cleanup": cleanup}
    result = operations[args.action](
        payload["source"], payload["entity"], payload["metadata"],
        payload["run_id"], root=Path(os.environ["POC_SERVER_ROOT"]),
    )
    json.dump(result, sys.stdout)


if __name__ == "__main__":
    main()
