#!/usr/bin/env python3
"""
Fetch New York City Citywide Payroll Data from data.cityofnewyork.us (Socrata)
and return yearly aggregates in the shared city schema.

Dataset: Citywide Payroll Data (Fiscal Year) (k397-673e)
Source: https://data.cityofnewyork.us/City-Government/Citywide-Payroll-Data-Fiscal-Year-/k397-673e
Licence: Public (NYC Open Data Terms of Use)
Update frequency: Annual

IMPORTANT: NYC's payroll data includes Department of Education employees
(pedagogical, per-session, paraprofessional, hourly support and admin staff),
who make up over half the city workforce. San Jose and San Francisco education
is run by separate school districts that do not appear in city payroll data.
To keep the comparison fair, this fetcher excludes all Dept of Education
agencies by default. The year_basis is fiscal (ending June 30).

This dataset does not include employee benefits, so total_cost and avg_comp
represent cash compensation only (base pay, overtime and other pay). This
matches how San Francisco is handled, where avg_comp uses total_salary
(cash only) for a fair cross-city comparison.
"""

import json
import sys
from urllib.parse import quote

import requests

DATASET_ID = "k397-673e"
BASE_URL = "https://data.cityofnewyork.us/resource/{}.json".format(DATASET_ID)
HEADERS = {
    "User-Agent": "SJ-Budget-Dashboard/2.0 (github.com/rohitDurbha/sj-budget-dashboard)",
    "Accept": "application/json",
}

# Education agency name patterns to exclude for a fair comparison
# with cities whose school districts are separate entities.
EDUCATION_EXCLUDE = (
    "agency_name NOT LIKE '%DEPT OF ED%' "
    "AND agency_name NOT LIKE '%DEPARTMENT OF EDUCATION%'"
)

# New York City population (US Census Bureau estimates via Census.gov)
# Source: Census Bureau annual population estimates and 2020 Decennial Census.
# 2025 and 2026 use the Census Bureau's latest published estimate and projection.
POPULATION = {
    2018: 8826377,
    2019: 8824751,
    2020: 8804190,
    2021: 8447958,
    2022: 8362665,
    2023: 8433834,
    2024: 8596825,
    2025: 8584629,
    2026: 8546038,
}


def fetch_aggregates(min_year=2018, max_year=2026):
    """Fetch yearly aggregates from NYC Socrata using server-side SoQL.

    Excludes Department of Education agencies so the comparison with
    cities that have separate school districts is meaningful.
    """
    query = (
        "SELECT fiscal_year, "
        "count(*) AS headcount, "
        "sum(regular_gross_paid) AS total_base, "
        "sum(total_ot_paid) AS total_ot, "
        "sum(total_other_pay) AS total_other, "
        "avg(regular_gross_paid + total_ot_paid + total_other_pay) AS avg_cash "
        "WHERE fiscal_year >= '{}' AND fiscal_year <= '{}' "
        "AND {} "
        "GROUP BY fiscal_year ORDER BY fiscal_year"
    ).format(min_year, max_year, EDUCATION_EXCLUDE)

    url = "{}?$query={}".format(BASE_URL, quote(query))
    resp = requests.get(url, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    return resp.json()


def build_yearly(raw_rows):
    """Convert Socrata aggregation rows into the shared city schema."""
    yearly = []
    for row in raw_rows:
        year = int(row["fiscal_year"])
        total_base = float(row["total_base"])
        total_ot = float(row["total_ot"])
        total_other = float(row["total_other"])
        total_cash = total_base + total_ot + total_other
        headcount = int(row["headcount"])
        avg_comp = float(row["avg_cash"])
        population = POPULATION.get(year, 0)
        per_capita = round(total_cash / population) if population > 0 else 0
        ot_rate = round(total_ot / total_base * 100, 1) if total_base > 0 else 0

        yearly.append({
            "year": year,
            "headcount": headcount,
            "total_cost": round(total_cash, 0),
            "total_base": round(total_base, 0),
            "total_ot": round(total_ot, 0),
            "total_benefits": 0,
            "avg_comp": round(avg_comp, 0),
            "per_capita": per_capita,
            "population": population,
            "ot_rate": ot_rate,
        })

    return yearly


def fetch_city_data(min_year=2018, max_year=2026):
    """Return the full city entry for cities.json."""
    print("  Fetching New York City payroll data (excluding education) ...")
    raw = fetch_aggregates(min_year, max_year)
    print("  Got {} fiscal years of data".format(len(raw)))

    yearly = build_yearly(raw)

    if yearly:
        last = yearly[-1]
        print(
            "  FY{} verification: {:,} employees (ex-education), "
            "${:,.0f} total cash comp, ${:,.0f} avg cash comp".format(
                last["year"], last["headcount"],
                last["total_cost"], last["avg_comp"]
            )
        )

    return {
        "name": "New York",
        "source_url": "https://data.cityofnewyork.us/d/k397-673e",
        "source_name": "NYC Open Data Citywide Payroll (Fiscal Year)",
        "licence": "NYC Open Data Terms of Use",
        "year_basis": "fiscal",
        "yearly": yearly,
    }


if __name__ == "__main__":
    data = fetch_city_data()
    print(json.dumps(data, indent=2))
