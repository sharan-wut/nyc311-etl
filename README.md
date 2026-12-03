# NYC 311 ETL Pipeline — Crew & Staffing Analytics

A beginner-friendly, end-to-end ETL project for a university data engineering
course. It downloads real NYC 311 service-request data from a public API, cleans
and validates it with pandas, loads a PostgreSQL star schema with `COPY`, and
answers eight operational business questions in SQL.

There is deliberately **no frontend or dashboard**. The deliverable is a
reproducible pipeline and the analysis behind it. The project uses **one real
API** only: the NYC 311 Socrata endpoint. It needs no API key and no `.env`
file.

---

## 1. Business Problem & Value

A New York City agency has a limited number of field staff. It needs to decide
where crews and phone/intake staff should go next. NYC 311 service requests
show what residents reported, when they reported it, where it happened, which
agency owns it, and how long it took to close.

The data answers practical questions:

* Which borough/complaint combinations take longest to resolve?
* Which high-volume complaint types consistently miss the 72-hour target?
* Which complaint types are accumulating the largest unresolved backlog?
* When does demand peak during the day, and which days are unusually busy?
* Which agencies need capacity or process help?

The value is **targeted staffing**: move crews toward slow, high-volume
problems; align shifts to real intake peaks; and spot agencies whose backlog is
large enough to require intervention.

---

## 2. Architecture

```text
NYC 311 Socrata API
        │
        ▼
data/raw/311_page_*.json
        │
        ▼
transform.py
        │
        ├──> data/clean/*.csv        (facts + dimensions)
        ├──> data/rejects/*.csv      (invalid rows)
        └──> charts/*.png            (3 static charts)
        │
        ▼
load.py  ── runs schema.sql (DROP/CREATE) ── COPY ... FROM STDIN
        │
        ▼
PostgreSQL star schema:
dim_agency, dim_borough, dim_complaint_type, fact_requests
        │
        ▼
queries.sql  ── 8 analytical business queries
```

Stage order is controlled by `run_pipeline.py`:

```text
extract.py  ->  transform.py  ->  load.py
```

---

## 3. Cleaning & Validation Decisions

The transformation stage follows these rules in order. Each decision is also
commented in `transform.py`.

| Rule | Action | Why it matters |
|---|---|---|
| Parse `created_date` / `closed_date` | Convert to timestamps with `errors="coerce"` | Duration math is impossible without real timestamps. |
| Parse latitude / longitude | Convert to float | Coordinates arrive as strings in JSON. |
| Normalize `incident_zip` | Strip `.0`, cut ZIP+4 to 5 digits, validate `^\d{5}$`; invalid ZIP -> `NULL` | A bad ZIP should not erase an otherwise usable request. |
| Reject missing `unique_key` | Move row to rejects | The key is the fact-table primary key; it cannot be invented. |
| Reject missing or future `created_date` | Move row to rejects | A missing/future creation time makes the record impossible to place in time. |
| Reject `closed_date < created_date` | Move row to rejects | A negative duration is logically impossible and would corrupt averages. |
| Bad coordinates outside NYC bounding box | Set **both** latitude and longitude to `NULL`, keep the row | GPS geocoding is noisy. The borough/agency/complaint counts are still valid, so dropping the request would lose useful volume data. |
| Deduplicate on `unique_key` | Keep the latest `created_date` record | The API should not duplicate keys, but retries/reloads can. One row per request keeps the fact table trustworthy. |
| Open requests (`closed_date IS NULL`) | Keep them | They represent real, current demand. |
| `resolution_hours` | `(closed_date - created_date)` in hours only when closed; `NULL` for open | Counting an open ticket's age as "resolution time" would badly inflate averages. |
| `sla_breach` | `TRUE` if resolution > 72h, `FALSE` if <= 72h, `NULL` if open | Three-state logic is honest: open tickets have not breached *yet*. |
| `is_outlier` | Flag resolution hours above the 99th percentile; do **not** delete | Outliers may be exactly the cases an agency wants to investigate. |
| Text standardization | Trim; title-case type/descriptor/agency name/channel; upper-case agency code and borough; fill missing descriptor/type with `Not Specified` | Prevents `"Noise"`, `"NOISE"`, and `" Noise "` from splitting the same category. |
| Borough placeholders | `UNSPECIFIED`, `NULL`, blank -> `UNKNOWN` | Keeps every fact row joinable to a borough dimension row. |
| `UNKNOWN` dimension members | Explicit ID `0` in `dim_agency` and `dim_borough` | Foreign keys are never `NULL`, so an `INNER JOIN` cannot silently drop rows. |

### Why bad timestamps are rejected but bad coordinates are not

A bad timestamp breaks the *measurement itself*: resolution hours, SLA breach,
daily trends, and hourly patterns all depend on time. A bad coordinate only
breaks *location visualization*. The request's borough, agency, complaint type,
and status can still answer volume and staffing questions, so the pipeline
keeps the row and nulls only the GPS pair.

---

## 4. Star Schema Rationale

```text
dim_agency(agency_id, agency_code, agency_name)
dim_borough(borough_id, borough_name)
dim_complaint_type(complaint_type_id, complaint_type, descriptor)
                  │
                  ▼
fact_requests(unique_key, created_at, closed_at,
              agency_id, borough_id, complaint_type_id,
              status, status_group, channel, zip, lat/lon,
              resolution_hours, time features, SLA, outlier flag)
```

**Why separate dimensions from facts?**

* Text fields such as agency names and complaint descriptions are stored once,
  not repeated across 679,058 fact rows.
* The fact table stays narrow and fast to scan for averages and counts.
* Filtering by borough or complaint type uses small integer keys and indexes.
* New descriptive attributes can be added to a dimension in one place.

**Why ID 0 = `UNKNOWN`?**

If a request has an unknown borough or agency, a `NULL` foreign key would make
an `INNER JOIN` drop that request without warning. ID `0` keeps the row, makes
the unknown volume explicit, and preserves totals. The pipeline also stops with
an error if any lookup fails, so silent row loss is not possible.

Indexes are created on `created_date_only`, `borough_id`,
`complaint_type_id`, and `agency_id` because those are the columns used by the
date, borough, complaint-type, and agency queries.

---

## 5. Design Trade-offs

| Decision | Choice | Why |
|---|---|---|
| Refresh strategy | Full refresh with `DROP TABLE ... CASCADE` and recreate | The study window is a fixed two months. A full refresh is simple, reproducible, and eliminates duplicate-load risk during testing. An incremental `UPSERT` would require watermarks, change detection, and more failure modes for no benefit here. |
| Bulk loading | `COPY ... FROM STDIN WITH CSV HEADER` via `io.StringIO` | `COPY` streams data directly into PostgreSQL. Row-by-row `INSERT` would be dramatically slower for a 679k-row fact table and would make reruns painful. |
| Raw data reuse | Skip API download when raw files exist; `--force` re-downloads | Transformation and SQL tuning can be repeated quickly without hitting the public API. |
| Library choice | `requests`, `pandas`, `matplotlib`, `psycopg2` only | These are standard teaching libraries. No scraping, ORM, or wrapper frameworks hide the logic. |
| Pagination | `$limit=50000`, `$offset`, deterministic `$order=created_date, unique_key` | A stable order prevents rows from being skipped or duplicated between pages. |
| Credentials | No API key; PostgreSQL values read from environment variables | The 311 endpoint is public, so the project needs no secret file. Database credentials stay out of source control. |

**Full-refresh trade-off:** it is not appropriate for a live production feed
that must preserve history. For a fixed, reproducible course project it is the
right amount of engineering.

**COPY trade-off:** `COPY` is less flexible than `INSERT` for per-row
validation, so validation is done earlier in pandas. That is intentional: bad
rows are rejected before they reach the database.

---

## 6. Query Findings (from the actual run)

**Dataset loaded:** 679,058 clean requests; 593,144 have a closure timestamp;
85,914 remain open. Citywide average resolution is **61.5 hours**, median is
**5.1 hours**, and **21.05%** of closed requests exceed 72 hours.

**Q1 — Top 20 slowest borough + complaint pairs.**
The unfiltered ranking is dominated by very small categories: for example,
Mobile Food Vendor appears with only 1–5 closed requests but about 1,439
average hours. That is a useful warning about small-sample noise. The
actionable high-volume pattern is **Food Establishment**, which is slow in
every borough: Brooklyn 990.0h (45 closed), Bronx 808.1h (11), Manhattan 706.9h
(96), Staten Island 665.3h (7), and Queens 658.6h (27). Those are credible
candidates for process review; Q2 provides the volume-filtered view.

**Q2 — High-volume complaint types slower than the citywide average.**
33 complaint types have more than 1,000 closed requests and an average above
the 61.5-hour citywide baseline. Examples: **Curb Condition** 343.6h (1,019
requests), **Consumer Complaint** 341.9h (2,401), **Graffiti** 281.2h (1,832),
**Appliance** 270.7h (3,166), **Rodent** 256.1h (3,270), and **Unsanitary
Condition** 244.3h (17,494). Many are housing/building conditions, pointing to
HPD-related workloads as the biggest process opportunity.

**Q3 — Five slowest complaint types in each borough.**
**Food Establishment is a top-five slow type in all five boroughs** (Bronx #4,
Brooklyn #2, Manhattan #3, Queens #3, Staten Island #2). Manhattan also shows
Smoking or Vaping at 640.3h on 99 requests, and Brooklyn shows Food
Establishment at 990.0h on 45 requests. The tiny categories at the top of each
borough list should be read as low-confidence signals, not firm rankings.

**Q4 — 7-day rolling complaint volume.**
The rolling average starts near 12,002 complaints/day, falls to about **10,305**
on 2026-11-08, then rises to a peak of **12,162** on 2026-11-18 before ending at
10,581 on 2026-11-30. The late-November rise is the clearest staffing signal in
the window.

**Q5 — Day-over-day change.**
The largest single-day increase is **+2,764 requests (+27.5%)** on 2026-11-09.
The largest drop is **−2,146 requests (−18.8%)** on Thanksgiving, 2026-11-26,
followed by a **+2,649 (+27.9%)** rebound on 2026-11-30. Holiday weeks need
flexible scheduling rather than a flat daily headcount.

**Q6 — SLA breach rate by agency (closed requests, >= 500).**
**DOHMH** has the highest breach rate at **66.30%** (5,074 of 7,653), followed
by DCWP 56.43%, DPR 53.86%, and **HPD 52.77%** (68,917 of 130,587). NYPD is at
0.01% (26 of 296,580), showing how different the agency workloads are. HPD is
the biggest absolute problem because of its very large volume, even though its
percentage is below DOHMH's.

**Q7 — High-volume complaint types with the largest unresolved backlog.**
The citywide open rate is **12.65%**. The biggest backlog risks are
**For Hire Vehicle Complaint 99.29% open** (3,341 of 3,365), Taxi Complaint
98.80% (1,729 of 1,750), Root/Sewer/Sidewalk Condition 98.49% (1,764 of 1,791),
**Food Establishment 92.69%** (2,396 of 2,585), and Smoking or Vaping 77.40%
(1,055 of 1,363). Food Establishment is both slow and overwhelmingly still
open, making it the clearest combined backlog and resolution-time problem.

**Q8 — Busiest hour per borough.**
The peak intake hour is **10:00** for Brooklyn (13,938 complaints), Manhattan
(9,408), Queens (9,447), and Staten Island (1,685). The Bronx peaks slightly
later at **11:00** (8,020). Intake and field shifts should be fully staffed by
9:00–10:00, with Bronx coverage extended toward 11:00.

---

## 7. Known Limitations

* **Seasonal window only:** October–November 2026. Heat complaints, holidays,
  and school schedules in this window may not represent summer or spring.
* **311 is reported demand, not true incidence:** under-reporting varies by
  neighborhood, language, and trust in government.
* **Single-source data:** the pipeline uses 311 records only. It cannot test
  external demand drivers or establish causal explanations for volume changes.
* **Open tickets are excluded from resolution averages:** that is deliberate to
  avoid inflating durations, but it means the averages describe completed work,
  not current backlog age.
* **Unfiltered top-N queries can surface tiny samples:** Q1 and Q3 show this.
  Q2's `HAVING COUNT(*) > 1000` is the reliable volume view.
* **No population normalization:** a borough with more residents naturally
  generates more requests; this project compares operational totals, not
  per-capita rates.
* **Six requests are labelled Closed by status but have no `closed_date`:** they
  stay in the fact table but have `NULL` resolution hours, just like open
  tickets. This is visible in the data-quality report.

---

## 8. 5-Minute Presentation Script / Outline

### 0:00–1:00 — Problem & Architecture

"An NYC agency has limited field staff and needs to know where to send them. I
used one real API: NYC 311 service requests for October–November 2026. The
pipeline is extract → transform → load → query: raw JSON lands in `data/raw`,
pandas cleans and rejects bad records, three charts and dimension/fact CSVs are
written, and `load.py` bulk-loads a Postgres star schema with `COPY`. There is
no dashboard — the value is the reproducible pipeline and the SQL analysis."

### 1:00–2:30 — Extraction & Cleaning Decisions

"Extraction paginated 679,598 raw requests in 14 pages of 50,000, using a stable
order on created date and unique key so no rows were skipped. In cleaning, I
rejected 540 rows where the close time was before the create time — impossible
negative durations. I did **not** reject bad GPS; I nulled the coordinates and
kept the request, because borough and agency counts are still useful. I kept
open tickets but set resolution hours to `NULL` so they do not inflate averages.
That left 679,058 clean requests. The data-quality report shows every reject
reason and null count."

### 2:30–4:00 — Star Schema & Key SQL Findings

"The star schema separates agency, borough, and complaint type into dimensions;
the fact table stores the event and measures. ID 0 `UNKNOWN` prevents inner
joins from silently dropping rows. The main findings: citywide average
resolution is 61.5 hours, but high-volume types like Unsanitary Condition
average 244 hours. Food Establishment is a top-five slow type in every borough
and is still open 92.7% of the time. HPD had 68,917 late requests, and DOHMH
had the highest breach rate at 66.3%. Demand peaks at 10 a.m. in four boroughs
and 11 a.m. in the Bronx, and the 7-day average rose to about 12,162
complaints/day by November 18."

### 4:00–5:00 — Limitations & Wrap-up

"This is one autumn window, based on reported complaints rather than true
incident rates. The pipeline is single-source, so it cannot prove external
causes of demand changes. Open tickets are excluded from resolution averages,
and unfiltered top-N rankings can be noisy when categories have very few
requests — which is why the high-volume queries use a 1,000-request threshold.
The takeaway for the agency is to target high-volume housing and
food-establishment workflows, staff intake around 10 a.m., and use flexible
holiday-week capacity. Thank you — I'm happy to take questions about the design
trade-offs."

---

## 9. Quick Start

```powershell
# From the nyc311-etl folder
python -m pip install -r requirements.txt

# Optional: override the local PostgreSQL defaults if needed
$env:PGHOST="localhost"
$env:PGPORT="5432"
$env:PGDATABASE="postgres"
$env:PGUSER="postgres"
$env:PGPASSWORD="your-password"

# Run all stages. Raw files are reused unless --force is supplied.
python run_pipeline.py
python run_pipeline.py --force   # re-download fresh API data

# Run the 8 business queries
psql -h localhost -U postgres -d postgres -f queries.sql
```

You can also run stages separately:

```powershell
python extract.py
python transform.py
python load.py
```

The code imports `psycopg2`; `requirements.txt` installs `psycopg2-binary`,
which is the same library packaged as a prebuilt wheel and is the easiest
option on Windows.

**Expected outputs**

* `data/raw/311_page_0001.json` … `311_page_0014.json`
* `data/clean/requests_clean.csv`,
  `dim_agency.csv`, `dim_borough.csv`, `dim_complaint_type.csv`
* `data/rejects/rejected_requests.csv`
* `charts/01_avg_resolution_by_borough.png`,
  `02_complaints_by_hour.png`, `03_daily_complaint_trend.png`

**PostgreSQL load result from the actual run**

```text
dim_agency                  15
dim_borough                  6
dim_complaint_type         934
fact_requests          679,058
```

The pipeline is idempotent for the fixed window: `load.py` drops and recreates
the schema each run, and `extract.py` reuses saved raw files unless `--force` is
used.
