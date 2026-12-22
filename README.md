# San José Budget & Compensation Intelligence Dashboard

**Live:** https://rohitdurbha.github.io/sj-budget-dashboard/

Interactive analysis of City of San José employee compensation spending, covering 7 years of data and 8,800+ employees across 22 departments.

## What It Analyzes

- **Total spending** by year, department, and compensation category with per-resident cost figures
- **Department drill-down** — click any department to see its spending, headcount, overtime, and benefits trends across all years
- **Department comparison** — select two departments to compare side by side with head-to-head metrics and trend charts
- **Overtime waste** — departments where OT exceeds 30% of base pay, with extreme cases highlighted
- **Year-over-year trends** — spending growth, headcount changes, cost-per-employee, per-capita spending, and benefits breakdown
- **Top earners** — highest paid employees and compensation distribution histograms
- **Per-capita context** — total compensation cost per San Jose resident, using US Census population estimates
- **Regional comparison** — compare San Jose compensation with neighboring cities (Santa Clara, Sunnyvale, Milpitas, Campbell, Los Gatos) using California State Controller data
- **Data export** — download department and top earner tables as CSV for further analysis

## Data Sources

| Source | Coverage | URL |
|---|---|---|
| Employee Compensation Plan | 2018-2024, ~8,800 employees/year | [data.sanjoseca.gov](https://data.sanjoseca.gov/dataset/employee-compensation-plan) |
| US Census ACS 1-Year Estimates | San Jose city population | [data.census.gov](https://data.census.gov/table/ACSDP1Y2023.DP05) |
| CA State Controller — Government Compensation | City compensation across California | [publicpay.ca.gov](https://publicpay.ca.gov) |

Data refreshes weekly via GitHub Actions from the official city open data portal. All compensation data is CC0 licensed.

## Architecture

Static HTML/CSS/JS dashboard using Chart.js, deployed on GitHub Pages. No backend server or API keys needed.

- `docs/index.html` — single-page dashboard with 6 analysis tabs
- `docs/data/summary.json` — aggregated data (yearly totals, department breakdowns, top earners, histograms)
- `scripts/build_data.py` — fetches CSVs from data.sanjoseca.gov and aggregates them
- `scripts/fetch_sco.py` — fetches State Controller data for regional city comparisons
- `.github/workflows/refresh-data.yml` — weekly data refresh (Sundays 05:17 UTC)
- `.github/workflows/deploy.yml` — deploys `docs/` to GitHub Pages on every push

## Local Development

```bash
pip install pandas numpy requests
python scripts/build_data.py
# Then open docs/index.html in a browser
```
