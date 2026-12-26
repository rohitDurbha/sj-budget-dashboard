#!/usr/bin/env python3
"""
Fetch San Francisco Employee Compensation data from data.sf.gov (Socrata)
and return yearly aggregates in the shared city schema.

Dataset: Employee Compensation (88g8-5mnd)
Source: https://data.sfgov.org/City-Management-and-Ethics/Employee-Compensation/88g8-5mnd
Licence: Open Data Commons Public Domain Dedication and License (PDDL)
Update frequency: Annual, with data back to 2013
"""

import json
import sys
from urllib.parse import quote

import requests

DATASET_ID = "88g8-5mnd"
BASE_URL = "https://data.sf.gov/resource/{}.json".format(DATASET_ID)
HEADERS = {
    "User-Agent": "SJ-Budget-Dashboard/2.0 (github.com/rohitDurbha/sj-budget-dashboard)",
    "Accept": "application/json",
}

# San Francisco city population (US Census Bureau ACS 1-Year Estimates)
# Source: https://data.census.gov/ table ACSDP1Y____.DP05 for San Francisco County
# 2024 and 2025 use the 2023 growth trend projection
POPULATION = {
    2013: 837442,
    2014: 845602,
    2015: 864816,
    2016: 870887,
    2017: 884363,
    2018: 883305,
    2019: 881549,
    2020: 873965,
    2021: 815201,
    2022: 808437,
    2023: 826417,
    2024: 839000,
    2025: 850000,
}


def fetch_aggregates(min_year=2018, max_year=2025):
    """Fetch yearly aggregates from SF Socrata using server-side SoQL."""
    query = (
        "SELECT year, "
        "count(*) AS headcount, "
        "sum(salaries) AS total_base, "
        "sum(overtime) AS total_ot, "
        "sum(other_salaries) AS total_other, "
        "sum(total_salary) AS sum_salary, "
        "sum(total_benefits) AS sum_benefits, "
        "sum(total_compensation) AS sum_comp, "
        "avg(total_salary) AS avg_cash "
        "WHERE year_type='Calendar' "
        "AND year >= '{}' AND year <= '{}' "
        "GROUP BY year ORDER BY year"
    ).format(min_year, max_year)

    url = "{}?$query={}".format(BASE_URL, quote(query))
    resp = requests.get(url, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    return resp.json()


def build_yearly(raw_rows):
    """Convert Socrata aggregation rows into the shared city schema."""
    yearly = []
    for row in raw_rows:
        year = int(row["year"])
        total_base = float(row["total_base"])
        total_ot = float(row["total_ot"])
        total_comp = float(row["sum_comp"])
        total_benefits = float(row["sum_benefits"])
        headcount = int(row["headcount"])
        avg_comp = float(row["avg_cash"])
        population = POPULATION.get(year, 0)
        per_capita = round(total_comp / population) if population > 0 else 0
        ot_rate = round(total_ot / total_base * 100, 1) if total_base > 0 else 0

        yearly.append({
            "year": year,
            "headcount": headcount,
            "total_cost": round(total_comp, 0),
            "total_base": round(total_base, 0),
            "total_ot": round(total_ot, 0),
            "total_benefits": round(total_benefits, 0),
            "avg_comp": round(avg_comp, 0),
            "per_capita": per_capita,
            "population": population,
            "ot_rate": ot_rate,
        })

    return yearly


def fetch_city_data(min_year=2018, max_year=2025):
    """Return the full city entry for cities.json."""
    print("  Fetching San Francisco compensation data ...")
    raw = fetch_aggregates(min_year, max_year)
    print("  Got {} years of data".format(len(raw)))

    yearly = build_yearly(raw)

    # Quick sanity check on the latest full year
    latest = [y for y in yearly if y["year"] <= 2025]
    if latest:
        last = latest[-1]
        print(
            "  {} verification: {:,} employees, ${:,.0f} total comp, "
            "${:,.0f} avg comp".format(
                last["year"], last["headcount"],
                last["total_cost"], last["avg_comp"]
            )
        )

    return {
        "name": "San Francisco",
        "source_url": "https://data.sfgov.org/d/88g8-5mnd",
        "source_name": "SF Open Data Employee Compensation",
        "licence": "PDDL",
        "year_basis": "calendar",
        "yearly": yearly,
    }


if __name__ == "__main__":
    data = fetch_city_data()
    print(json.dumps(data, indent=2))
