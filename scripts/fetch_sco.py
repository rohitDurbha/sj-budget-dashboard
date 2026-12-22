#!/usr/bin/env python3
"""
Fetch California State Controller compensation data for neighboring cities,
aggregate per city per year, and write docs/data/cities.json.

The State Controller publishes raw CSV exports at publicpay.ca.gov covering
all California cities. Each year's file contains every reported employee
position for every city in the state. We download the ZIP, extract the CSV,
filter to our target cities, and aggregate.

Data source: California State Controller's Office — Government Compensation
in California (publicpay.ca.gov). Data is self-reported by each city.

Run locally:  python scripts/fetch_sco.py
Run in CI:    python scripts/fetch_sco.py --fail-on-empty
"""

import argparse
import csv
import io
import json
import os
import sys
import zipfile
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import requests

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SCO_URL = "https://publicpay.ca.gov/Reports/RawExport.aspx?file={year}_City.zip"

# Years to fetch — matching the San Jose direct data range
YEARS = list(range(2018, 2025))

# Cities to include (entity names as they appear in the SCO data)
# The SCO data uses "Entity Name" which typically matches the city name.
# We use case-insensitive matching and try common variations.
TARGET_CITIES = {
    "san jose":      {"display": "San Jose",      "population": {2018: 1030119, 2019: 1021795, 2020: 1013240, 2021: 1004516, 2022: 983489, 2023: 971233, 2024: 971233}},
    "santa clara":   {"display": "Santa Clara",   "population": {2018: 127647, 2019: 127151, 2020: 127647, 2021: 126723, 2022: 129488, 2023: 131118, 2024: 131118}},
    "sunnyvale":     {"display": "Sunnyvale",      "population": {2018: 153185, 2019: 155805, 2020: 155860, 2021: 152323, 2022: 155550, 2023: 157958, 2024: 157958}},
    "milpitas":      {"display": "Milpitas",       "population": {2018: 80273, 2019: 80430, 2020: 80273, 2021: 76683, 2022: 80063, 2023: 81280, 2024: 81280}},
    "campbell":      {"display": "Campbell",       "population": {2018: 42584, 2019: 42276, 2020: 42584, 2021: 41795, 2022: 43305, 2023: 43896, 2024: 43896}},
    "los gatos":     {"display": "Los Gatos",      "population": {2018: 31943, 2019: 31794, 2020: 31943, 2021: 33311, 2022: 33529, 2023: 34211, 2024: 34211}},
}

# Normalize entity name to our key
def normalize_entity(name):
    """Map an SCO entity name to one of our target city keys, or None."""
    if not name:
        return None
    n = name.strip().lower()
    # Remove common prefixes
    for prefix in ("city of ", "town of "):
        if n.startswith(prefix):
            n = n[len(prefix):]
    # Direct match
    if n in TARGET_CITIES:
        return n
    # Try without trailing qualifiers
    for key in TARGET_CITIES:
        if n.startswith(key):
            return key
    return None


HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/zip, application/octet-stream, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://publicpay.ca.gov/Reports/RawExport.aspx",
}
OUT_DIR = Path(__file__).parent.parent / "docs" / "data"

# Shared session for cookie persistence across requests
_session = None

def get_session():
    """Get or create a requests session with cookies from the main page."""
    global _session
    if _session is not None:
        return _session
    _session = requests.Session()
    _session.headers.update(HEADERS)
    # Visit the main Raw Export page first to establish cookies
    try:
        _session.get("https://publicpay.ca.gov/Reports/RawExport.aspx", timeout=30)
    except Exception:
        pass  # Continue even if the initial page visit fails
    return _session


# ---------------------------------------------------------------------------
# Column mapping
# ---------------------------------------------------------------------------
# The SCO CSV columns have changed over the years. We map known variations.

def find_column(headers, candidates):
    """Find the first matching column name from candidates (case-insensitive)."""
    lower_headers = {h.lower().strip(): h for h in headers}
    for c in candidates:
        if c.lower() in lower_headers:
            return lower_headers[c.lower()]
    return None


def parse_money(val):
    """Parse a money string to float."""
    if not val:
        return 0.0
    s = str(val).replace(",", "").replace("$", "").replace('"', "").strip()
    try:
        return float(s)
    except (ValueError, TypeError):
        return 0.0


# ---------------------------------------------------------------------------
# Fetching and parsing
# ---------------------------------------------------------------------------

def fetch_year(year):
    """Download and parse one year's SCO City data, returning per-city aggregates."""
    session = get_session()
    # Try HTTPS first, then HTTP as fallback
    urls = [
        SCO_URL.format(year=year),
        SCO_URL.format(year=year).replace("https://", "http://"),
    ]
    print(f"  Fetching {year} from publicpay.ca.gov …", flush=True)

    resp = None
    for url in urls:
        try:
            resp = session.get(url, timeout=120, allow_redirects=True)
            resp.raise_for_status()
            # Check if response is actually a ZIP (not an HTML error page)
            content_type = resp.headers.get("Content-Type", "").lower()
            first_bytes = resp.content[:4] if resp.content else b""
            # ZIP files start with PK\x03\x04
            if first_bytes[:2] == b"PK":
                break  # Got a valid ZIP
            # If Content-Type says HTML or the content looks like HTML, try next URL
            if "html" in content_type or resp.content[:100].strip().startswith(b"<"):
                print(f"    Got HTML instead of ZIP from {url.split('?')[0]}, trying fallback …", flush=True)
                resp = None
                continue
            break  # Non-HTML, non-ZIP — try parsing anyway
        except Exception as e:
            print(f"    Request failed for {url}: {e}", file=sys.stderr)
            resp = None
            continue

    if resp is None:
        print(f"  X {year}: download failed — no valid ZIP response", file=sys.stderr)
        return year, None

    # Extract CSV from ZIP
    try:
        zf = zipfile.ZipFile(io.BytesIO(resp.content))
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            print(f"  X {year}: no CSV found in ZIP", file=sys.stderr)
            return year, None
        csv_content = zf.read(csv_names[0]).decode("latin-1")
    except Exception as e:
        print(f"  X {year}: ZIP extraction failed — {e}", file=sys.stderr)
        return year, None

    # The first few lines are a disclaimer — skip lines until we find the header
    lines = csv_content.split("\n")
    header_idx = None
    for i, line in enumerate(lines[:10]):
        # The header row contains "Entity Name" or "entity name"
        if "entity name" in line.lower() and ("total wages" in line.lower() or "regular pay" in line.lower() or "annual" in line.lower()):
            header_idx = i
            break
    if header_idx is None:
        # Try skipping first 4 lines (the known disclaimer count)
        header_idx = 4 if len(lines) > 5 else 0

    csv_text = "\n".join(lines[header_idx:])
    reader = csv.DictReader(io.StringIO(csv_text))

    if not reader.fieldnames:
        print(f"  X {year}: could not parse CSV headers", file=sys.stderr)
        return year, None

    # Map columns
    col_entity = find_column(reader.fieldnames, ["Entity Name", "entity_name"])
    col_dept = find_column(reader.fieldnames, ["Department / Subdivision", "Department/Subdivision", "Department", "department"])
    col_position = find_column(reader.fieldnames, ["Position", "Classification", "classification"])
    col_elected = find_column(reader.fieldnames, ["Elected Official", "elected_official", "Elected"])

    # Wage columns — newer files split Total Wages into components
    col_total_wages = find_column(reader.fieldnames, ["Total Wages", "total_wages"])
    col_regular = find_column(reader.fieldnames, ["Annual Regular Pay", "Regular Pay", "regular_pay"])
    col_overtime = find_column(reader.fieldnames, ["Overtime Pay", "overtime_pay", "Overtime"])
    col_lump = find_column(reader.fieldnames, ["Lump Sum Pay", "Lump-Sum Pay", "lump_sum_pay"])
    col_other_pay = find_column(reader.fieldnames, ["Other Pay", "other_pay"])

    # Benefits columns
    col_retirement_emp = find_column(reader.fieldnames, [
        "Employees Retirement Cost Covered", "Retirement Plan - Employees' Share",
        "Employer Contribution: Retirement Plan", "retirement_employee_share"
    ])
    col_retirement_er = find_column(reader.fieldnames, [
        "Defined Benefit Plan Contribution", "Defined Benefit Plan - Employer's Share",
        "Employer Contribution: Defined Benefit Plan", "defined_benefit_employer_share"
    ])
    col_deferred = find_column(reader.fieldnames, [
        "Deferred Compensation Plan", "Deferred Compensation/Defined Contribution",
        "deferred_compensation"
    ])
    col_health = find_column(reader.fieldnames, [
        "Health Dental Vision", "Health, Dental, Vision",
        "Employer Contribution: Health, Dental, Vision", "health_dental_vision"
    ])
    col_total_retirement = find_column(reader.fieldnames, [
        "Total Retirement & Health Cost", "Total Retirement and Health Cost",
        "total_retirement_health"
    ])

    if not col_entity:
        print(f"  X {year}: 'Entity Name' column not found. Headers: {reader.fieldnames[:5]}", file=sys.stderr)
        return year, None

    # Aggregate per city
    city_data = defaultdict(lambda: {
        "headcount": 0, "total_wages": 0.0, "regular_pay": 0.0,
        "overtime": 0.0, "lump_sum": 0.0, "other_pay": 0.0,
        "retirement": 0.0, "health": 0.0, "deferred": 0.0,
        "total_benefits": 0.0, "total_cost": 0.0,
    })

    row_count = 0
    matched_count = 0

    for row in reader:
        row_count += 1
        entity = row.get(col_entity, "")
        city_key = normalize_entity(entity)
        if city_key is None:
            continue

        matched_count += 1
        d = city_data[city_key]
        d["headcount"] += 1

        # Wages
        if col_total_wages:
            total_w = parse_money(row.get(col_total_wages, ""))
            d["total_wages"] += total_w
        else:
            reg = parse_money(row.get(col_regular, "")) if col_regular else 0
            ot = parse_money(row.get(col_overtime, "")) if col_overtime else 0
            lump = parse_money(row.get(col_lump, "")) if col_lump else 0
            other = parse_money(row.get(col_other_pay, "")) if col_other_pay else 0
            d["total_wages"] += reg + ot + lump + other
            d["regular_pay"] += reg
            d["overtime"] += ot
            d["lump_sum"] += lump
            d["other_pay"] += other

        if col_regular and col_total_wages:
            d["regular_pay"] += parse_money(row.get(col_regular, ""))
        if col_overtime and col_total_wages:
            d["overtime"] += parse_money(row.get(col_overtime, ""))

        # Benefits
        ret_emp = parse_money(row.get(col_retirement_emp, "")) if col_retirement_emp else 0
        ret_er = parse_money(row.get(col_retirement_er, "")) if col_retirement_er else 0
        deferred = parse_money(row.get(col_deferred, "")) if col_deferred else 0
        health = parse_money(row.get(col_health, "")) if col_health else 0

        if col_total_retirement:
            total_ben = parse_money(row.get(col_total_retirement, ""))
        else:
            total_ben = ret_emp + ret_er + deferred + health

        d["retirement"] += ret_emp + ret_er
        d["deferred"] += deferred
        d["health"] += health
        d["total_benefits"] += total_ben

    # Compute total_cost from accumulated totals
    for city_key, d in city_data.items():
        d["total_cost"] = d["total_wages"] + d["total_benefits"]

    print(f"  OK {year}: {row_count:,} total rows, {matched_count:,} matched target cities, {len(city_data)} cities found")
    return year, dict(city_data)


def build_cities_json():
    """Build the cities comparison JSON."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--fail-on-empty", action="store_true")
    args = parser.parse_args()

    print("Fetching State Controller compensation data for neighboring cities …")

    all_data = {}  # year -> {city_key -> aggregates}

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(fetch_year, yr): yr for yr in YEARS}
        for fut in as_completed(futures):
            yr, data = fut.result()
            if data:
                all_data[yr] = data

    if not all_data:
        print("ERROR: No SCO data loaded.", file=sys.stderr)
        if args.fail_on_empty:
            sys.exit(1)
        return

    # Reshape into per-city yearly arrays
    cities = {}
    for city_key, info in TARGET_CITIES.items():
        yearly = []
        for yr in sorted(all_data.keys()):
            if city_key in all_data[yr]:
                d = all_data[yr][city_key]
                pop = info["population"].get(yr, info["population"].get(max(info["population"].keys())))
                avg_comp = d["total_wages"] / d["headcount"] if d["headcount"] > 0 else 0
                per_capita = d["total_cost"] / pop if pop > 0 else 0
                ot_rate = (d["overtime"] / d["regular_pay"] * 100) if d["regular_pay"] > 0 else 0
                yearly.append({
                    "year": yr,
                    "headcount": d["headcount"],
                    "total_wages": round(d["total_wages"]),
                    "total_benefits": round(d["total_benefits"]),
                    "total_cost": round(d["total_cost"]),
                    "regular_pay": round(d["regular_pay"]),
                    "overtime": round(d["overtime"]),
                    "avg_comp": round(avg_comp),
                    "per_capita": round(per_capita),
                    "ot_rate": round(ot_rate, 1),
                    "population": pop,
                })
        if yearly:
            latest_pop = info["population"].get(max(info["population"].keys()))
            cities[info["display"]] = {
                "slug": city_key.replace(" ", "-"),
                "population": latest_pop,
                "yearly": yearly,
            }

    OUT_DIR.mkdir(parents=True, exist_ok=True)

    payload = {
        "updated": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "source": "California State Controller — Government Compensation in California (publicpay.ca.gov)",
        "cities": cities,
    }

    out_path = OUT_DIR / "cities.json"
    with open(out_path, "w") as f:
        json.dump(payload, f, separators=(",", ":"))

    size_kb = out_path.stat().st_size / 1024
    n_cities = len(cities)
    n_years = len(all_data)
    print(f"Wrote {out_path} ({size_kb:.1f} KB) — {n_cities} cities, {n_years} years")
    print("Done.")


if __name__ == "__main__":
    build_cities_json()
