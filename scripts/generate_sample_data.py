"""Generates the deliberately messy sample data set in data/samples/.

The output is deterministic (fixed seed), so the committed files can be regenerated
byte-for-byte:

    python scripts/generate_sample_data.py

Defects injected on purpose, so that every cleaning step and quality check has work:
- customers: stray whitespace, mixed-case e-mails, invalid e-mails, country names
  instead of ISO codes, unparseable signup dates, assorted boolean spellings,
  duplicated customer records (a later corrected version of the same customer).
- orders: duplicated rows, blank and non-numeric quantities, negative quantities,
  impossible dates, missing discounts, inconsistent status casing, unknown statuses.
"""

from __future__ import annotations

import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

SEED = 42
OUT = Path(__file__).resolve().parents[1] / "data" / "samples"

FIRST = [
    "Ana",
    "Luis",
    "Marta",
    "Jorge",
    "Lucía",
    "Carlos",
    "Sofía",
    "Diego",
    "Elena",
    "Pablo",
    "Valentina",
    "Mateo",
    "Camila",
    "Andrés",
    "Paula",
    "Javier",
    "Daniela",
    "Tomás",
]
LAST = [
    "García",
    "Martínez",
    "López",
    "Sánchez",
    "Pérez",
    "Gómez",
    "Díaz",
    "Torres",
    "Ramírez",
    "Flores",
    "Rojas",
    "Castro",
    "Ortiz",
    "Silva",
]
COUNTRIES = {
    "ES": "Spain",
    "MX": "Mexico",
    "CO": "Colombia",
    "AR": "Argentina",
    "CL": "Chile",
    "PE": "Peru",
    "US": "United States",
}
PRODUCTS = {
    "SKU-1001": 19.99,
    "SKU-1002": 34.50,
    "SKU-1003": 7.25,
    "SKU-1004": 129.00,
    "SKU-1005": 54.90,
    "SKU-1006": 12.00,
    "SKU-1007": 249.99,
    "SKU-1008": 3.99,
}
STATUSES = ["completed"] * 8 + ["cancelled", "refunded", "pending"]
START = date(2026, 1, 1)


def customers(rng: random.Random) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for i in range(1, 301):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        code = rng.choice(list(COUNTRIES))
        email = f"{first}.{last}{i}@example.com".lower().replace("í", "i").replace("é", "e")
        email = email.replace("ó", "o").replace("á", "a").replace("ú", "u")
        row: dict[str, object] = {
            "customer_id": f"C{i:04d}",
            "name": f"{first} {last}",
            "email": email,
            "country": code,
            "signup_date": (START - timedelta(days=rng.randint(0, 900))).isoformat(),
            "is_active": rng.choice(["true", "false", "yes", "no", "Y", "N", "1", "0"]),
        }
        roll = rng.random()
        if roll < 0.08:
            row["name"] = f"  {row['name']}  "
        elif roll < 0.14:
            row["email"] = str(row["email"]).upper()
        elif roll < 0.18:
            row["email"] = str(row["email"]).replace("@", " at ")  # invalid
        elif roll < 0.26:
            row["country"] = rng.choice(
                [COUNTRIES[code], COUNTRIES[code].lower(), f" {code.lower()} "]
            )
        elif roll < 0.29:
            row["signup_date"] = rng.choice(["not available", "2025-02-30", ""])
        rows.append(row)
    # A later, corrected export of 10 customers (same id, updated e-mail).
    for row in rng.sample(rows[:200], 10):
        corrected = dict(row)
        corrected["email"] = (
            str(row["email"])
            .strip()
            .lower()
            .replace(" at ", "@")
            .replace("@example.com", "@mail.example.com")
        )
        rows.append(corrected)
    return rows


def orders(rng: random.Random) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for i in range(1, 2001):
        sku = rng.choice(list(PRODUCTS))
        row = {
            "order_id": f"O{i:05d}",
            "customer_id": f"C{rng.randint(1, 300):04d}",
            "sku": sku,
            "order_date": (START + timedelta(days=rng.randint(0, 89))).isoformat(),
            "quantity": str(rng.choice([1, 1, 1, 2, 2, 3, 4, 5])),
            "unit_price": f"{PRODUCTS[sku]:.2f}",
            "discount": rng.choice(["0", "0", "0", "0.05", "0.1", "0.15", ""]),
            "status": rng.choice(STATUSES),
        }
        roll = rng.random()
        if roll < 0.015:
            row["quantity"] = rng.choice(["", "two", "1.5"])
        elif roll < 0.025:
            row["quantity"] = str(-rng.randint(1, 3))
        elif roll < 0.032:
            row["order_date"] = rng.choice(["2026-02-30", "2026-13-01", "unknown"])
        elif roll < 0.10:
            row["status"] = rng.choice([" Completed", "COMPLETED", "Cancelled "])
        elif roll < 0.105:
            row["status"] = "lost_in_transit"
        rows.append(row)
    # Re-delivered rows from a retried export.
    rows.extend(dict(r) for r in rng.sample(rows, 40))
    rng.shuffle(rows)
    return rows


def main() -> None:
    rng = random.Random(SEED)
    OUT.mkdir(parents=True, exist_ok=True)
    with (OUT / "customers.jsonl").open("w", encoding="utf-8", newline="\n") as handle:
        for row in customers(rng):
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    order_rows = orders(rng)
    with (OUT / "orders.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(order_rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(order_rows)
    print(f"wrote {OUT / 'customers.jsonl'} and {OUT / 'orders.csv'} ({len(order_rows)} orders)")


if __name__ == "__main__":
    main()
