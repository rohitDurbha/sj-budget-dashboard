#!/usr/bin/env python3
"""
Fetch San José Employee Compensation CSVs from data.sanjoseca.gov,
aggregate them, and write docs/data/summary.json for the static dashboard.

Run locally:  python scripts/build_data.py
Run in CI:    python scripts/build_data.py --fail-on-empty
"""

import argparse
import json
import os
import sys
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path

import numpy as np
import pandas as pd
import requests

warnings.filterwarnings("ignore")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

COMP_BASE = (
    "https://data.sanjoseca.gov/dataset/3f671aee-9aec-4015-8a5a-5f92803b2534"
    "/resource/{rid}/download/{fname}"
)
COMP_URLS = {
    2018: ("420cb8e2-89d6-46af-a85f-069e81b41f42", "employee-compensation-2018.csv"),
    2019: ("83751b72-9da2-421d-bb16-715957f54dd4", "employee-compensation-2019.csv"),
    2020: ("56242183-5c74-4a20-85d7-b85421443477", "employee-compensation-2020.csv"),
    2021: ("205afc93-b3d2-4199-8d44-14a435b84dd7", "employee-compensation-2021.csv"),
    2022: ("efbf228b-f436-4297-aef2-48980ae1f579", "employee-compensation-2022.csv"),
    2023: ("6f269eb5-7d88-45d3-8911-881545c6e521", "employee-compensation-2023.csv"),
    2024: ("bc7e0721-8467-43e1-a9c1-1beedcf442f1", "employee-compensation-2024.csv"),
}

HEADERS = {"User-Agent": "SJ-Budget-Dashboard/2.0 (github.com/rohitDurbha/sj-budget-dashboard)"}
TOP_EARNERS_PER_YEAR = 25
EXTREME_OT_PER_YEAR = 20

OUT_DIR = Path(__file__).parent.parent / "docs" / "data"


# ---------------------------------------------------------------------------
# Fetching
# ---------------------------------------------------------------------------

def fetch_csv(year: int, rid: str, fname: str) -> tuple[int, pd.DataFrame | None]:
    url = COMP_BASE.format(rid=rid, fname=fname)
    try:
        resp = requests.get(url, headers=HEADERS, timeout=60, allow_redirects=True)
        resp.raise_for_status()
        content = resp.content.decode("utf-8-sig", errors="replace")
        df = pd.read_csv(StringIO(content), low_memory=False)
        df["Year"] = year
        print(f"  ✓ {year}: {len(df):,} rows")
        return year, df
    except Exception as e:
        print(f"  ✗ {year}: {e}", file=sys.stderr)
        return year, None


def load_all() -> pd.DataFrame:
    print("Fetching compensation data …")
    frames = []
    with ThreadPoolExecutor(max_workers=7) as pool:
        futures = {
            pool.submit(fetch_csv, yr, rid, fname): yr
            for yr, (rid, fname) in COMP_URLS.items()
        }
        for fut in as_completed(futures):
            yr, df = fut.result()
            if df is not None:
                frames.append(df)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------

def clean_money(series: pd.Series) -> pd.Series:
    if isinstance(series, pd.DataFrame):
        series = series.iloc[:, 0]
    return pd.to_numeric(
        series.astype(str)
        .str.replace(",", "", regex=False)
        .str.replace("$", "", regex=False)
        .str.replace('"', "", regex=False)
        .str.strip(),
        errors="coerce",
    ).fillna(0.0)


COL_RULES = [
    ("name",        ["name"]),
    ("department",  ["department"]),
    ("job_title",   ["job title", "jobtitle"]),
    ("total_comp",  ["total cash"]),
    ("base_pay",    ["base pay"]),
    ("overtime",    ["overtime"]),
    ("sick_vac",    ["sick", "vacation"]),
    ("other_cash",  ["other cash"]),
    ("dc",          ["defined contribution"]),
    ("medical",     ["medical", "dental"]),
    ("retirement",  ["retirement"]),
    ("ltd",         ["long term", "long-term"]),
    ("misc",        ["misc"]),
]

MONEY_COLS = ["total_comp", "base_pay", "overtime", "sick_vac", "other_cash",
              "dc", "medical", "retirement", "ltd", "misc"]


def normalize(df: pd.DataFrame) -> pd.DataFrame:
    df = df.loc[:, ~df.columns.duplicated()]
    mapped: dict[str, str] = {}
    used_targets: set[str] = set()
    for col in df.columns:
        cl = col.strip().lower()
        for target, keywords in COL_RULES:
            if target in used_targets:
                continue
            if any(kw in cl for kw in keywords):
                mapped[col] = target
                used_targets.add(target)
                break
    df = df.rename(columns=mapped)
    df = df.loc[:, ~df.columns.duplicated()]

    for col in MONEY_COLS:
        if col in df.columns:
            df[col] = clean_money(df[col])

    benefit_cols = [c for c in ["dc", "medical", "retirement", "ltd", "misc"] if c in df.columns]
    df["total_benefits"] = df[benefit_cols].sum(axis=1) if benefit_cols else 0.0

    if "total_comp" not in df.columns:
        cash_cols = [c for c in ["base_pay", "overtime", "sick_vac", "other_cash"] if c in df.columns]
        df["total_comp"] = df[cash_cols].sum(axis=1)

    df["total_cost"] = df["total_comp"] + df["total_benefits"]

    if "overtime" in df.columns and "base_pay" in df.columns:
        df["ot_rate"] = np.where(df["base_pay"] > 0, df["overtime"] / df["base_pay"] * 100, 0.0)
    else:
        df["ot_rate"] = 0.0

    return df


# ---------------------------------------------------------------------------
# Aggregation helpers
# ---------------------------------------------------------------------------

def safe_sum(series: pd.Series) -> float:
    return float(series.sum())


def yearly_agg(df: pd.DataFrame) -> list[dict]:
    rows = []
    for yr, g in df.groupby("Year"):
        rows.append({
            "year": int(yr),
            "headcount": int(len(g)),
            "total_spend": round(safe_sum(g["total_cost"]), 0),
            "total_cash": round(safe_sum(g["total_comp"]), 0),
            "total_base": round(safe_sum(g.get("base_pay", pd.Series([0]))), 0),
            "total_ot": round(safe_sum(g.get("overtime", pd.Series([0]))), 0),
            "total_benefits": round(safe_sum(g["total_benefits"]), 0),
            "avg_comp": round(float(g["total_comp"].mean()), 0),
            "composition": {
                "base_pay": round(safe_sum(g.get("base_pay", pd.Series([0]))), 0),
                "overtime": round(safe_sum(g.get("overtime", pd.Series([0]))), 0),
                "sick_vac": round(safe_sum(g.get("sick_vac", pd.Series([0]))), 0),
                "other_cash": round(safe_sum(g.get("other_cash", pd.Series([0]))), 0),
                "medical": round(safe_sum(g.get("medical", pd.Series([0]))), 0),
                "retirement": round(safe_sum(g.get("retirement", pd.Series([0]))), 0),
                "other_benefits": round(
                    safe_sum(g.get("dc", pd.Series([0])))
                    + safe_sum(g.get("ltd", pd.Series([0])))
                    + safe_sum(g.get("misc", pd.Series([0]))),
                    0,
                ),
            },
        })
    rows.sort(key=lambda r: r["year"])
    return rows


def dept_agg(df: pd.DataFrame) -> list[dict]:
    if "department" not in df.columns:
        return []
    rows = []
    for (yr, dept), g in df.groupby(["Year", "department"]):
        base = safe_sum(g.get("base_pay", pd.Series([0])))
        ot = safe_sum(g.get("overtime", pd.Series([0])))
        medical = safe_sum(g.get("medical", pd.Series([0])))
        retirement = safe_sum(g.get("retirement", pd.Series([0])))
        other_ben = (
            safe_sum(g.get("dc", pd.Series([0])))
            + safe_sum(g.get("ltd", pd.Series([0])))
            + safe_sum(g.get("misc", pd.Series([0])))
        )
        rows.append({
            "year": int(yr),
            "dept": str(dept),
            "headcount": int(len(g)),
            "total_spend": round(safe_sum(g["total_cost"]), 0),
            "total_cash": round(safe_sum(g["total_comp"]), 0),
            "total_base": round(base, 0),
            "total_ot": round(ot, 0),
            "total_benefits": round(safe_sum(g["total_benefits"]), 0),
            "medical": round(medical, 0),
            "retirement": round(retirement, 0),
            "other_benefits": round(other_ben, 0),
            "avg_comp": round(float(g["total_comp"].mean()), 0),
            "ot_rate": round((ot / base * 100) if base > 0 else 0.0, 1),
        })
    return rows


def top_earners(df: pd.DataFrame) -> list[dict]:
    rows = []
    for yr, g in df.groupby("Year"):
        top = g.nlargest(TOP_EARNERS_PER_YEAR, "total_comp")
        for _, r in top.iterrows():
            rows.append({
                "year": int(yr),
                "name": str(r.get("name", "")).strip(),
                "dept": str(r.get("department", "")).strip(),
                "title": str(r.get("job_title", "")).strip(),
                "total_comp": round(float(r["total_comp"]), 0),
                "base_pay": round(float(r.get("base_pay", 0)), 0),
                "overtime": round(float(r.get("overtime", 0)), 0),
                "total_benefits": round(float(r["total_benefits"]), 0),
            })
    return rows


def extreme_ot(df: pd.DataFrame) -> list[dict]:
    if "overtime" not in df.columns or "base_pay" not in df.columns:
        return []
    mask = df["overtime"] > df["base_pay"]
    ex = df[mask]
    rows = []
    for yr, g in ex.groupby("Year"):
        top = g.nlargest(EXTREME_OT_PER_YEAR, "overtime")
        for _, r in top.iterrows():
            rows.append({
                "year": int(yr),
                "name": str(r.get("name", "")).strip(),
                "dept": str(r.get("department", "")).strip(),
                "title": str(r.get("job_title", "")).strip(),
                "base_pay": round(float(r["base_pay"]), 0),
                "overtime": round(float(r["overtime"]), 0),
                "total_comp": round(float(r["total_comp"]), 0),
            })
    return rows


def comp_hist(df: pd.DataFrame) -> list[dict]:
    """25-bucket histogram of total_comp for each year."""
    rows = []
    for yr, g in df.groupby("Year"):
        vals = g["total_comp"].dropna()
        if len(vals) == 0:
            continue
        counts, edges = np.histogram(vals, bins=25, range=(0, vals.quantile(0.99)))
        for i, count in enumerate(counts):
            rows.append({
                "year": int(yr),
                "lo": round(float(edges[i]), 0),
                "hi": round(float(edges[i + 1]), 0),
                "count": int(count),
            })
    return rows


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fail-on-empty", action="store_true")
    args = parser.parse_args()

    raw = load_all()
    if raw.empty:
        print("ERROR: No data loaded.", file=sys.stderr)
        if args.fail_on_empty:
            sys.exit(1)
        return

    print(f"Processing {len(raw):,} rows …")
    df = normalize(raw)

    OUT_DIR.mkdir(parents=True, exist_ok=True)

    payload = {
        "updated": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "source": "data.sanjoseca.gov — Employee Compensation Plan (CC0)",
        "years": sorted(df["Year"].unique().tolist()),
        "yearly": yearly_agg(df),
        "departments": dept_agg(df),
        "top_earners": top_earners(df),
        "extreme_ot": extreme_ot(df),
        "comp_hist": comp_hist(df),
    }

    out_path = OUT_DIR / "summary.json"
    with open(out_path, "w") as f:
        json.dump(payload, f, separators=(",", ":"))

    size_kb = out_path.stat().st_size / 1024
    print(f"Wrote {out_path} ({size_kb:.1f} KB)")
    print("Done.")


if __name__ == "__main__":
    main()
