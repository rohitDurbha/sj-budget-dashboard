# Civic Pay Dashboard Roadmap

## Live link

https://rohitdurbha.github.io/sj-budget-dashboard/

The site deploys from `docs/` through GitHub Actions. San José data refreshes every Sunday at 05:17 UTC from data.sanjoseca.gov, and the regional data refreshes in the same workflow.

## Bugs found on the live site

None currently open. The Regional Comparison tab was empty because publicpay.ca.gov blocks scripted downloads; it was replaced with a city-level data pipeline that fetches from each city's own open data portal.

## Completed work

1. Static HTML, CSS and JavaScript dashboard in `docs/` with Chart.js charts.
2. `scripts/build_data.py` fetches seven years of San José compensation CSVs and writes `docs/data/summary.json`.
3. `refresh-data.yml` keeps the data current every week, and `deploy.yml` publishes `docs/` on every push.
4. Per-capita figures using US Census ACS population estimates for San José.
5. Department drill-down with year-by-year charts and a table for each department.
6. Department comparison mode that places two departments side by side.
7. Department search filter and CSV export for departments and top earners.
8. Benefits breakdown (medical, retirement and other) in the trends view and in each department drill-down.
9. Regional Comparison tab with city-level data pipeline (`scripts/build_cities.py` and `scripts/cities/`), replacing the blocked State Controller approach.
10. San Francisco added to Regional Comparison (2018-2025) using data.sf.gov Socrata API, with Census ACS population for per-capita figures. Cross-checked 2023 totals at 0% gap against the portal's own aggregation.
11. New York City added to Regional Comparison (FY 2018-2025) using Citywide Payroll Data via Socrata API. Education agencies excluded for fair comparison with cities where schools are run by separate districts. FY 2023 headcount of 282,143 reconciled against NYS Comptroller report (281,917, gap 0.1%). Benefits not available in dataset so total compensation reflects cash only.

## City expansion plan

The goal is one new city added on every scheduled alternate-day session that lands on this repository. Each city must come from an official government source and must show up on the live site with accurate, reconciled numbers before the session ends.

### Steps for each new city

1. **Discover.** Take the next city from the queue below. Search its official open data portal, its controller or finance department pages and the State Controller's records for employee compensation or payroll data with department, base pay, overtime, other pay and benefits. Record the dataset URL, licence, update frequency and the years covered.
2. **Ingest.** Add a fetcher in `scripts/cities/<city>.py` that downloads only what is needed. Use the portal API with server-side aggregation where it exists, such as SoQL on Socrata portals, so the workflow never pulls millions of raw rows when a grouped query will do.
3. **Clean.** Drop duplicate rows, rows with zero or negative total pay, and test or placeholder records. Standardise department names, trim whitespace, convert pay fields to numbers and record how many rows each rule removed.
4. **Relate.** Map each city department to the shared department groups listed below, using a checked-in mapping file at `scripts/cities/department_map.csv`. Mark whether the city reports by calendar year or fiscal year, and attach the Census ACS population for each year so per-capita figures use the same source for every city.
5. **Transform.** Write the city into the shared schema below and add it to `docs/data/cities.json`. Keep the file compact by storing yearly and department-group totals, not individual employees.
6. **Visualize.** Make sure every regional chart, the comparison table and the city selector pick up the new city without code changes per city. Add a freshness date and a source link for the city in the page footer.
7. **Verify.** Reconcile the new totals against a figure the city publishes itself, such as a budget book, an annual financial report or the portal's own summary, and accept a gap of no more than five percent. Load the live site after deployment and confirm that every chart for the new city renders with real numbers.

If a city has no usable official source, record it under "Cities checked without usable data" with the reason and the date, then move to the next city in the same session.

### Shared city schema

Each city entry in `docs/data/cities.json` holds the city name, the source URL, the year basis (calendar or fiscal), the last refresh date, and for each year the population, employee count, base pay, overtime, other pay, benefits and total compensation, both citywide and for each department group.

### Shared department groups

Police, Fire and EMS, Public Works and Transportation, Parks and Recreation, Library, Utilities (water, power and sewer), Airport and Port, Planning and Housing, Education, General Government and Administration, and Other. Cities that run their own utilities, airports or ports should be shown both with and without those groups, because otherwise large enterprise departments make the per-capita comparison misleading.

### City queue

The queue mixes California cities with large cities in other states, so the comparison shows San José against both its neighbors and its national peers.

| Order | City | Official source | Status |
|---|---|---|---|
| ~~1~~ | ~~San Francisco, CA~~ | ~~data.sfgov.org Employee Compensation (88g8-5mnd)~~ | **Done** — added 2026-12-26 |
| ~~2~~ | ~~New York, NY~~ | ~~Citywide Payroll Data (k397-673e)~~ | **Done** — added 2026-12-30, FY 2018-2025, education agencies excluded |
| 3 | Boston, MA | [Employee Earnings Report](https://data.boston.gov/dataset/employee-earnings-report), one CSV per calendar year from 2011 | Dataset confirmed, ready to ingest |
| 4 | Philadelphia, PA | [City Employee Earnings](https://opendataphilly.org/datasets/city-employee-earnings) through the city's Carto SQL API, 2019 on, updated each quarter | Dataset confirmed, ready to ingest |
| 5 | Los Angeles, CA | [controllerdata.lacity.org](https://controllerdata.lacity.org) payroll datasets from the City Controller | Portal confirmed, dataset ID to pin down |
| 6 | Seattle, WA | [City of Seattle Wage Data (2khk-5ukd)](https://data.seattle.gov/d/2khk-5ukd) | Holds hourly wage rates, not amounts paid, so it may only support a pay-rate comparison |
| 7 | Oakland, CA | [data.oaklandca.gov](https://data.oaklandca.gov) Socrata portal | Payroll dataset to verify |
| 8 | San Diego, CA | [data.sandiego.gov](https://data.sandiego.gov/datasets/) operating budget datasets | Budget data confirmed, compensation data to verify |
| 9 | Palo Alto, CA | [data.paloalto.gov](https://data.paloalto.gov) | Payroll or budget dataset to verify |
| 10 | Santa Clara, Sunnyvale, Milpitas, Campbell, Los Gatos | State Controller raw exports at [publicpay.ca.gov](https://publicpay.ca.gov/Reports/RawExport.aspx) | Blocked on the download problem above |

After the queue is done, continue with other large US cities that publish official payroll data, such as Chicago, Austin, Baltimore, Denver and Washington DC, along with large California cities such as Sacramento and Long Beach, checking each portal first.

### Comparing cities in other states fairly

Cities outside California differ in what their payroll covers, so each one needs a scope note before its numbers sit next to San José. New York and Boston pay public school staff through the city, while San José schools are run by separate districts, so the Education group must be shown separately and left out of the default comparison. Pay levels should also be shown next to the local cost of living, using each metro area's Consumer Price Index from the Bureau of Labor Statistics, so a reader can tell high pay from a high-cost city.

### Cities checked without usable data

No cities have been checked and rejected so far.

## Visualization backlog

1. A city picker that applies to every regional chart, with San José always shown as the reference line.
2. Per-capita and per-employee views side by side, so a reader can tell whether a city spends more because it pays more or because it employs more people.
3. Department-group comparison across cities, starting with Police and Fire because those groups exist in every city.
4. Overtime share of base pay by city and by department group, which extends the existing overtime analysis beyond San José.
5. A clear note on every chart that mixes fiscal and calendar years, with the year basis shown in the tooltip.
6. Inflation-adjusted totals as an optional toggle, using each city's own metro-area CPI from the Bureau of Labor Statistics.
7. Automatic population updates from the Census API so per-capita figures stay current without manual edits.

## Data quality checks

Every refresh should fail loudly, without overwriting good data, when a city's yearly total moves by more than 25 percent from the year before without a matching change in employee count, when a department group goes missing, or when the reconciliation gap against the city's own published figure grows above five percent. The previous data stays in place and is marked stale in the page when a source fails.

## Needs Rohit

- **State Controller data.** publicpay.ca.gov returns HTML in place of a ZIP file when a script requests it, even with browser-like headers. A manual download from https://publicpay.ca.gov/Reports/RawExport.aspx followed by a local run of `python scripts/fetch_sco.py` and a commit of `docs/data/cities.json` would unblock the five neighboring cities right away. Scheduled sessions keep working through the city-level sources in the queue in the meantime.

## Data sources

| Source | URL | Licence |
|---|---|---|
| San José Employee Compensation Plan (2018 to 2024) | https://data.sanjoseca.gov/dataset/employee-compensation-plan | CC0 |
| US Census Bureau ACS 1-Year Estimates | https://data.census.gov/table/ACSDP1Y2023.DP05 | Public |
| San José OpenGov Budget Transparency | https://sanjoseca.opengov.com/transparency | Public |
| San José Budget Documents (PDF) | https://www.sanjoseca.gov/your-government/departments-offices/office-of-the-city-manager/budget/budget-documents | Public |
| San Francisco Employee Compensation (2018-2025) | https://data.sf.gov/City-Management-and-Ethics/Employee-Compensation/88g8-5mnd | Public |
| NYC Citywide Payroll Data, FY 2018-2025 (education excluded) | https://data.cityofnewyork.us/City-Government/Citywide-Payroll-Data-Fiscal-Year-/k397-673e | Public |
| California State Controller Government Compensation | https://publicpay.ca.gov | Public |

New city sources are added to this table and to the README in the same commit that adds the city.
