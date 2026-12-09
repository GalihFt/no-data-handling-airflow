"""TC14 helper-level demonstration, isolated from the six real staging files."""
import logging
import tempfile
from pathlib import Path

from scripts.generate_dummy_data import generate
from scripts.transformation import inspect_data, transform, save_to_l1, cleanup


def main():
    logging.basicConfig(level=logging.INFO)
    with tempfile.TemporaryDirectory(prefix="poc-cleanup-") as temporary:
        root = Path(temporary)
        generate(root=root)
        metadata = inspect_data("motorkux", "customer", root, "tc14")
        metadata = transform("motorkux", "customer", metadata, "tc14", root)
        metadata = save_to_l1("motorkux", "customer", metadata, "tc14", root)
        path = Path(metadata["input_path"])
        path.write_bytes(path.read_bytes() + b"\n")
        try:
            cleanup("motorkux", "customer", metadata, "tc14", root)
        except RuntimeError as error:
            assert path.exists()
            logging.info("EXPECTED FAILURE: %s; staging retained. Helper test, not DAG execution.", error)
        else:
            raise AssertionError("Cleanup should have failed")


if __name__ == "__main__":
    main()
