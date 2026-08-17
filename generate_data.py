"""
Generate synthetic pricing CSV feeds and drop them into data/landing/.

Run for two dates to demonstrate incremental loading:
    python generate_data.py --date 2026-01-01
    python generate_data.py --date 2026-01-02   ← some costs change → SCD2 kicks in
"""
import argparse
import csv
import os
import random
from datetime import datetime

CATEGORIES  = ["Connectors", "Sensors", "Cables", "Controllers", "Power"]
COMPETITORS = ["AlphaParts", "BetaSupply", "GammaDist"]
N_PRODUCTS  = 50
LANDING_DIR = os.path.join(os.path.dirname(__file__), "data", "landing")


def generate_products(run_date: datetime, seed: int) -> list[dict]:
    """Full snapshot of products — ~20% get a cost change on later runs."""
    random.seed(seed)
    rows = []
    for pid in range(1, N_PRODUCTS + 1):
        base = round(random.uniform(5, 500), 2)
        cost = round(base * random.choice([1.0, 1.0, 1.0, 1.0, 1.08]), 2)
        rows.append({
            "product_id":   pid,
            "product_name": f"{random.choice(CATEGORIES)} Part {pid}",
            "category":     random.choice(CATEGORIES),
            "cost":         cost,
            "file_date":    run_date.strftime("%Y-%m-%d"),
        })
    return rows


def generate_prices(run_date: datetime, seed: int) -> list[dict]:
    """One price observation per product × competitor — appended each run."""
    random.seed(seed + 1)
    rows = []
    for pid in range(1, N_PRODUCTS + 1):
        for comp in COMPETITORS:
            rows.append({
                "product_id":  pid,
                "competitor":  comp,
                "price":       round(random.uniform(5, 550), 2),
                "captured_at": run_date.strftime("%Y-%m-%d"),
                "file_date":   run_date.strftime("%Y-%m-%d"),
            })
    return rows


def write_csv(rows: list[dict], path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="feed date YYYY-MM-DD")
    args = ap.parse_args()

    run_date = datetime.strptime(args.date, "%Y-%m-%d")
    seed     = int(run_date.timestamp())
    date_str = args.date

    products = generate_products(run_date, seed)
    prices   = generate_prices(run_date, seed)

    write_csv(products, os.path.join(LANDING_DIR, f"products_{date_str}.csv"))
    write_csv(prices,   os.path.join(LANDING_DIR, f"prices_{date_str}.csv"))

    print(f"[{date_str}] generated {len(products)} products, {len(prices)} price observations → data/landing/")


if __name__ == "__main__":
    main()
