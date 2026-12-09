"""Reproducible fictional batches; never run automatically by the DAG."""
import argparse
import logging
import random
from pathlib import Path

import pandas as pd

try:
    from scripts.transformation import ROOT, SOURCES, entity_path
except ModuleNotFoundError:  # Supports python scripts/generate_dummy_data.py
    from transformation import ROOT, SOURCES, entity_path

LOG = logging.getLogger(__name__)
SCENARIOS = ["all_data", "motorkux_empty", "astranet_empty", "all_empty", "partial_data",
             "header_only", "zero_byte", "corrupt_data", "invalid_schema", "transformation_error"]


def datasets(seed=42):
    rng = random.Random(seed)
    cities = [("Jakarta", "DKI Jakarta"), ("Bandung", "Jawa Barat"), ("Surabaya", "Jawa Timur")]
    vehicles = [{"vehicle_id": f"V{i:03}", "vehicle_name": f" Model {i} ",
                 "vehicle_type": rng.choice(["SCOOTER", "SPORT", "COMMUTER"]),
                 "brand": " demo motors ", "production_year": 2020 + i % 6,
                 "price": 15000000 + i * 500000} for i in range(1, 31)]
    customers = [{"customer_id": f"C{i:03}", "customer_name": f" Customer Dummy {i} ",
                  "email": f"CUSTOMER{i}@example.invalid", "phone_number": f"DUMMY-{i:04}",
                  "city": rng.choice(cities)[0], "registration_date": f"2025-01-{i % 28 + 1:02}"}
                 for i in range(1, 101)]
    dealers = []
    for i in range(1, 21):
        city, province = rng.choice(cities)
        dealers.append({"dealer_id": f"D{i:03}", "dealer_name": f" Dealer Demo {i} ",
                        "city": city, "province": province, "status": rng.choice([" active ", "aktif", "inactive"])})
    sales, inventory, transactions = [], [], []
    for i in range(1, 501):
        vehicle = rng.choice(vehicles)
        dealer = rng.choice(dealers)["dealer_id"]
        customer = rng.choice(customers)["customer_id"]
        sales.append({"sales_id": f"S{i:04}", "customer_id": customer,
                      "vehicle_id": vehicle["vehicle_id"], "dealer_id": dealer,
                      "sales_date": f"2025-06-{i % 28 + 1:02}", "quantity": rng.randint(1, 3),
                      "unit_price": vehicle["price"]})
        transactions.append({"transaction_id": f"T{i:04}", "dealer_id": dealer,
                             "customer_id": customer, "transaction_date": f"2025-06-{i % 28 + 1:02}",
                             "transaction_type": rng.choice([" sale ", "payment", "refund"]),
                             "amount": vehicle["price"]})
        if i <= 300:
            inventory.append({"inventory_id": f"I{i:04}", "dealer_id": dealer,
                              "vehicle_id": vehicle["vehicle_id"], "snapshot_date": "2025-06-30",
                              "stock_qty": rng.randint(0, 30), "minimum_stock": 5})
    return {"customer": pd.DataFrame(customers), "sales": pd.DataFrame(sales),
            "vehicle": pd.DataFrame(vehicles), "dealer": pd.DataFrame(dealers),
            "inventory": pd.DataFrame(inventory), "transaction": pd.DataFrame(transactions)}


def generate(scenario="all_data", reset=False, seed=42, root=ROOT):
    if scenario not in SCENARIOS:
        raise ValueError(f"Unknown scenario {scenario}")
    # No arbitrary directory reset: only the six known files in this project's
    # staging. Preflight all paths before performing any mutation.
    paths = {(s, e): entity_path(root, "staging", s, e) for s, es in SOURCES.items() for e in es}
    existing = [p for p in paths.values() if p.exists()]
    if existing and not reset:
        raise FileExistsError("Staging already contains data; pass --reset to explicitly replace known dummy files")
    for path in paths.values():
        if path.exists() and not path.is_file():
            raise ValueError(f"Expected a regular file: {path}")
    for path in existing:
        path.unlink()
    data = datasets(seed)
    for (source, entity), path in paths.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        skip = (scenario == "all_empty" or scenario == f"{source}_empty" or
                (scenario == "partial_data" and entity in ["customer", "inventory"]))
        if skip:
            continue
        frame = data[entity].copy()
        if scenario == "header_only":
            frame = frame.iloc[:0]
        if scenario == "zero_byte":
            path.write_bytes(b"")
        elif scenario == "corrupt_data" and entity == "sales":
            path.write_text(','.join(frame.columns) + '\n"unterminated', encoding="utf-8")
        else:
            if scenario == "invalid_schema" and entity == "customer":
                frame = frame.drop(columns="email")
            if scenario == "transformation_error" and entity == "sales":
                frame["quantity"] = frame["quantity"].astype(str)
                frame.loc[0, "quantity"] = "NOT_A_NUMBER"
            frame.to_csv(path, index=False)
        LOG.info("scenario=%s path=%s rows=%s", scenario, path, len(frame))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, default="all_data")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--reset", action="store_true", help="Replace ONLY six known project staging CSV files")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    generate(args.scenario, args.reset, args.seed)


if __name__ == "__main__":
    main()
