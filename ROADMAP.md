# San José Budget Dashboard — Roadmap

## Live link

https://rohitdurbha.github.io/sj-budget-dashboard/

GitHub Pages deployment from `docs/` via GitHub Actions.
Data refreshes weekly (Sundays 05:17 UTC) from data.sanjoseca.gov and publicpay.ca.gov.

## Bugs found on the live site

- None yet.

## Work items

- [x] Build static HTML/CSS/JS dashboard in `docs/` with Chart.js charts
- [x] Write `scripts/build_data.py` — fetches 7 years of CSVs, writes `docs/data/summary.json`
- [x] Add `refresh-data.yml` — weekly GitHub Actions workflow to keep data current
- [x] Add `deploy.yml` — GitHub Pages deployment on every push to `docs/`
- [x] Add per-capita figures using US Census ACS population estimates for San Jose
- [x] Add department trend drill-down — clicking a department shows its year-by-year charts and table
- [x] Add department comparison mode — select two departments side by side
- [x] Add department search filter and CSV export for departments and top earners
- [x] Add benefits breakdown chart in Year-over-Year trends and department drill-down
- [x] Add per-department benefits breakdown (medical, retirement, other) to data pipeline
- [x] Add neighboring cities (Santa Clara, Sunnyvale, Milpitas, Campbell, Los Gatos) regional comparison using State Controller data
- [ ] Add Census API integration for automatic population updates

## Needs Rohit

- **SCO data download**: publicpay.ca.gov returns HTML instead of ZIP when fetched programmatically (even with session cookies and browser-like headers). The regional comparison tab is built and ready but shows "data not yet available" until the download works. Options: (1) download ZIPs manually from https://publicpay.ca.gov/Reports/RawExport.aspx and commit as `docs/data/cities.json`, (2) check if the site has a new API or requires CAPTCHA, (3) use transparentcalifornia.com or lab.data.ca.gov as alternative sources.

## Data sources

| Source | URL | License |
|---|---|---|
| Employee Compensation Plan (2018–2024) | https://data.sanjoseca.gov/dataset/employee-compensation-plan | CC0 |
| US Census Bureau ACS 1-Year Estimates | https://data.census.gov/table/ACSDP1Y2023.DP05 | Public |
| OpenGov Budget Transparency | https://sanjoseca.opengov.com/transparency | Public |
| Budget Documents (PDF) | https://www.sanjoseca.gov/your-government/departments-offices/office-of-the-city-manager/budget/budget-documents | Public |
| CA State Controller — Government Compensation | https://publicpay.ca.gov | Public |
