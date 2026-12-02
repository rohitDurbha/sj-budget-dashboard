# San José Budget Dashboard — Roadmap

## Live link

https://rohitdurbha.github.io/sj-budget-dashboard/

GitHub Pages deployment from `docs/` via GitHub Actions.
Data refreshes weekly (Sundays 05:17 UTC) from data.sanjoseca.gov.

## Bugs found on the live site

- None yet — first deployment.

## Work items

- [x] Build static HTML/CSS/JS dashboard in `docs/` with Chart.js charts
- [x] Write `scripts/build_data.py` — fetches 7 years of CSVs, writes `docs/data/summary.json`
- [x] Add `refresh-data.yml` — weekly GitHub Actions workflow to keep data current
- [x] Add `deploy.yml` — GitHub Pages deployment on every push to `docs/`
- [ ] Run `refresh-data` workflow once to populate real data (triggers automatically; can also run manually from Actions tab)
- [ ] Add neighboring cities (Santa Clara, Sunnyvale, Milpitas, Campbell, Los Gatos) once SJ data is confirmed working
- [ ] Add per-capita figures (requires population data from Census API)
- [ ] Add department trend drill-down — clicking a department shows its year-by-year chart

## Needs Rohit

One one-time click to turn on GitHub Pages:

1. Open https://github.com/rohitDurbha/sj-budget-dashboard/settings/pages
2. Under **Source**, choose **Deploy from a branch**
3. Branch: **gh-pages** · Folder: **/ (root)**
4. Click **Save**

The site will be live at https://rohitdurbha.github.io/sj-budget-dashboard/ within a minute.
No secrets or tokens are needed — the deploy and data-refresh workflows both run with the built-in `GITHUB_TOKEN`.

## Data sources

| Source | URL | License |
|---|---|---|
| Employee Compensation Plan (2018–2024) | https://data.sanjoseca.gov/dataset/employee-compensation-plan | CC0 |
| OpenGov Budget Transparency | https://sanjoseca.opengov.com/transparency | Public |
| Budget Documents (PDF) | https://www.sanjoseca.gov/your-government/departments-offices/office-of-the-city-manager/budget/budget-documents | Public |
