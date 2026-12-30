#!/usr/bin/env python3
"""
Build docs/data/cities.json for the Regional Comparison tab.

Combines San Jose data from summary.json with data fetched from
other cities' official open data portals. Each city module lives
in scripts/cities/<city>.py and exposes fetch_city_data().

Run locally:  python scripts/build_cities.py
Run in CI:    python scripts/build_cities.py --fail-on-empty
"""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

DATA_DIR = Path(__file__).parent.parent / "docs" / "data"

# San Jose city population (US Census Bureau ACS 1-Year Estimates)
SJ_POPULATION = {
    2018: 1035317,
    2019: 1021795,
    2020: 1013240,
    2021: 1004516,
    2022: 1013240,
    2023: 1026908,
    2024: 1037529,
}


def load_san_jose():
    """Extract San Jose yearly data from summary.json."""
    summary_path = DATA_DIR / "summary.json"
    if not summary_path.exists():
        print("  WARNING: summary.json not found, skipping San Jose")
        return None

    with open(summary_path) as f:
        data = json.load(f)

    yearly = []
    for row in data["yearly"]:
        year = row["year"]
        population = SJ_POPULATION.get(year, 0)
        total_cost = row["total_spend"]
        per_capita = round(total_cost / population) if population > 0 else 0
        total_base = row.get("total_base", 0) or 0
        total_ot = row.get("total_ot", 0) or 0
        ot_rate = round(total_ot / total_base * 100, 1) if total_base > 0 else 0

        yearly.append({
            "year": year,
            "headcount": row["headcount"],
            "total_cost": round(total_cost, 0),
            "total_base": round(total_base, 0),
            "total_ot": round(total_ot, 0),
            "total_benefits": round(row.get("total_benefits", 0) or 0, 0),
            "avg_comp": round(row["avg_comp"], 0),
            "per_capita": per_capita,
            "population": population,
            "ot_rate": ot_rate,
        })

    return {
        "name": "San Jose",
        "source_url": "https://data.sanjoseca.gov/dataset/employee-compensation-plan",
        "source_name": "San Jose Open Data Employee Compensation",
        "licence": "CC0",
        "year_basis": "calendar",
        "yearly": yearly,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fail-on-empty", action="store_true")
    args = parser.parse_args()

    cities = {}

    # Always include San Jose as the reference city
    print("Loading San Jose from summary.json ...")
    sj = load_san_jose()
    if sj:
        cities["San Jose"] = sj
        print("  San Jose: {} years loaded".format(len(sj["yearly"])))
    else:
        print("  ERROR: Could not load San Jose data", file=sys.stderr)
        if args.fail_on_empty:
            sys.exit(1)

    # Import and fetch each city module
    city_modules = []
    try:
        from cities.san_francisco import fetch_city_data as fetch_sf
        city_modules.append(("San Francisco", fetch_sf))
    except ImportError as e:
        print("  WARNING: Could not import san_francisco: {}".format(e))

    try:
        from cities.new_york import fetch_city_data as fetch_nyc
        city_modules.append(("New York", fetch_nyc))
    except ImportError as e:
        print("  WARNING: Could not import new_york: {}".format(e))

    for name, fetcher in city_modules:
        try:
            print("Loading {} ...".format(name))
            data = fetcher()
            cities[data["name"]] = data
            print("  {}: {} years loaded".format(data["name"], len(data["yearly"])))
        except Exception as e:
            print("  ERROR fetching {}: {}".format(name, e), file=sys.stderr)
            # Keep going with other cities

    if not cities:
        print("ERROR: No city data loaded at all", file=sys.stderr)
        if args.fail_on_empty:
            sys.exit(1)
        return

    payload = {
        "updated": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "cities": {},
    }

    for name, city_data in cities.items():
        payload["cities"][name] = {
            "source_url": city_data["source_url"],
            "source_name": city_data["source_name"],
            "licence": city_data["licence"],
            "year_basis": city_data["year_basis"],
            "yearly": city_data["yearly"],
        }

    out_path = DATA_DIR / "cities.json"
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w") as f:
        json.dump(payload, f, separators=(",", ":"))

    size_kb = out_path.stat().st_size / 1024
    print("Wrote {} ({:.1f} KB) with {} cities".format(out_path, size_kb, len(cities)))


if __name__ == "__main__":
    main()
