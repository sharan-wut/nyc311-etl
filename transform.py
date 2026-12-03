"""
transform.py -- Stage 2 of the NYC 311 ETL pipeline.

This is the cleaning and validation stage. The goal is not only to make the
data loadable, but to make each decision explainable:

* Bad timestamps break duration calculations, so those rows are rejected.
* Bad coordinates are probably geocoding noise, but the request's borough,
  agency, and complaint type are still valuable, so only the coordinates are
  nulled out.
* Open requests are kept but excluded from resolution-hour averages, because
  an unfinished request has no known resolution time yet.

All outputs are plain CSV files so they can be inspected in Excel and loaded
into Postgres with COPY.
"""

import argparse
import json
import re

import matplotlib

matplotlib.use("Agg")  # write PNG files without opening a GUI window
import matplotlib.pyplot as plt
import pandas as pd

import config

ZIP_CODE_PATTERN = re.compile(r"^\d{5}$")


# ---------------------------------------------------------------------------
# Small, reusable cleaning helpers
# ---------------------------------------------------------------------------
def clean_text(series: pd.Series, fill_value: str, case: str = "title") -> pd.Series:
    """
    Trim whitespace, treat dummy null strings as missing, and normalize case.

    Values such as "NULL" and "" appear in public data often enough that we
    treat them as real missing values. Filling missing descriptors/types keeps
    every fact row joinable to a dimension row.
    """
    text = series.astype("string").str.strip()
    dummy_nulls = text.str.upper().isin(["", "NULL", "NAN", "NONE"])
    text = text.mask(text.isna() | dummy_nulls, pd.NA)

    if case == "upper":
        text = text.str.upper()
    elif case == "title":
        text = text.str.title()

    return text.fillna(fill_value)


def clean_zip_value(value) -> object:
    """Convert one ZIP value to a 5-digit string, or missing if it cannot be."""
    if pd.isna(value):
        return pd.NA

    text = str(value).strip()

    # Numeric ZIPs sometimes arrive as 10001.0 after JSON parsing.
    if text.endswith(".0"):
        text = text[:-2]

    # ZIP+4 values look like 10001-1234; the first five digits are enough.
    if "-" in text:
        text = text.split("-", maxsplit=1)[0].strip()

    return text if text else pd.NA


def clean_borough(series: pd.Series) -> pd.Series:
    """
    Upper-case borough names and map placeholders to a real 'UNKNOWN' member.

    Using the literal string 'UNKNOWN' (instead of leaving NaN) means every
    request can be linked to the ID 0 dimension row later.
    """
    text = series.astype("string").str.strip().str.upper()
    placeholders = text.isin(["", "NULL", "NAN", "UNSPECIFIED"])
    return text.mask(text.isna() | placeholders, "UNKNOWN")


def build_agency_dimension(requests: pd.DataFrame) -> pd.DataFrame:
    """Build dim_agency with an explicit ID 0 UNKNOWN member."""
    pairs = requests[["agency", "agency_name"]].drop_duplicates()

    # ID 0 is reserved for the unknown member, so do not add it a second time.
    pairs = pairs[~((pairs["agency"] == "UNKNOWN") & (pairs["agency_name"] == "UNKNOWN"))]
    pairs = pairs.sort_values(["agency", "agency_name"]).reset_index(drop=True)

    rows = [{"agency_id": 0, "agency_code": "UNKNOWN", "agency_name": "UNKNOWN"}]
    for index, row in pairs.iterrows():
        rows.append(
            {
                "agency_id": index + 1,
                "agency_code": row["agency"],
                "agency_name": row["agency_name"],
            }
        )
    return pd.DataFrame(rows)


def build_borough_dimension(requests: pd.DataFrame) -> pd.DataFrame:
    """Build dim_borough with an explicit ID 0 UNKNOWN member."""
    real_boroughs = sorted(
        name for name in requests["borough"].dropna().unique() if name != "UNKNOWN"
    )
    rows = [{"borough_id": 0, "borough_name": "UNKNOWN"}]
    for index, borough_name in enumerate(real_boroughs, start=1):
        rows.append({"borough_id": index, "borough_name": borough_name})
    return pd.DataFrame(rows)


def build_complaint_type_dimension(requests: pd.DataFrame) -> pd.DataFrame:
    """Build the complaint type/descriptor dimension with stable IDs."""
    pairs = requests[["complaint_type", "descriptor"]].drop_duplicates()
    pairs = pairs.sort_values(["complaint_type", "descriptor"]).reset_index(drop=True)

    pairs.insert(0, "complaint_type_id", range(1, len(pairs) + 1))
    return pairs


# ---------------------------------------------------------------------------
# Main transformation steps
# ---------------------------------------------------------------------------
def read_raw_requests() -> pd.DataFrame:
    """Load every raw 311 page into one DataFrame and keep all columns."""
    page_paths = sorted(config.RAW_DIR.glob("311_page_*.json"))
    if not page_paths:
        raise FileNotFoundError(
            f"No raw 311 pages found in {config.RAW_DIR}. Run extract.py first."
        )

    pages = []
    for page_path in page_paths:
        with open(page_path, "r", encoding="utf-8") as file:
            records = json.load(file)
        pages.append(pd.DataFrame(records))
        print(f"Read {len(records):,} rows from {page_path.name}")

    raw = pd.concat(pages, ignore_index=True)

    # If a field is completely absent from the API response, reindex creates
    # the column as all-missing so the rest of the code can rely on it.
    raw = raw.reindex(columns=config.NYC_311_COLUMNS)
    return raw


def cast_and_standardize(raw: pd.DataFrame) -> pd.DataFrame:
    """Apply typecasting and standardization before validation."""
    working = raw.copy()

    # --- Typecasting ------------------------------------------------------
    working["created_date"] = pd.to_datetime(working["created_date"], errors="coerce")
    working["closed_date"] = pd.to_datetime(working["closed_date"], errors="coerce")
    working["latitude"] = pd.to_numeric(working["latitude"], errors="coerce")
    working["longitude"] = pd.to_numeric(working["longitude"], errors="coerce")

    key_text = working["unique_key"].astype("string").str.strip()
    working["unique_key_numeric"] = pd.to_numeric(key_text, errors="coerce")

    working["incident_zip"] = (
        working["incident_zip"].map(clean_zip_value).astype("string")
    )

    # --- Standardization --------------------------------------------------
    working["borough"] = clean_borough(working["borough"])
    working["agency"] = clean_text(working["agency"], "UNKNOWN", case="upper")
    working["agency_name"] = clean_text(working["agency_name"], "Unknown", case="title")
    working["complaint_type"] = clean_text(
        working["complaint_type"], "Not Specified", case="title"
    )
    working["descriptor"] = clean_text(
        working["descriptor"], "Not Specified", case="title"
    )
    working["status"] = clean_text(working["status"], "Not Specified", case="title")
    working["open_data_channel_type"] = clean_text(
        working["open_data_channel_type"], "Not Specified", case="title"
    )

    # Keep a row when only the ZIP is invalid; a ZIP is not required for the
    # business questions, so dropping the whole request would lose useful data.
    valid_zip = working["incident_zip"].str.fullmatch(ZIP_CODE_PATTERN.pattern)
    working.loc[~valid_zip.fillna(False), "incident_zip"] = pd.NA

    # GPS errors do not invalidate the request itself. Null both coordinates
    # when the pair is missing or outside the NYC bounding box.
    latitude_ok = working["latitude"].between(config.NYC_LAT_MIN, config.NYC_LAT_MAX)
    longitude_ok = working["longitude"].between(config.NYC_LON_MIN, config.NYC_LON_MAX)
    coordinates_ok = latitude_ok & longitude_ok
    working["latitude"] = working["latitude"].where(coordinates_ok)
    working["longitude"] = working["longitude"].where(coordinates_ok)

    return working


def validate_and_split(working: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Separate invalid rows from usable rows and attach a reject_reason.

    Validation order is intentional: the first matched reason is recorded.
    """
    key_text = working["unique_key"].astype("string").str.strip()
    missing_key = (key_text.isna() | key_text.eq("")).fillna(False)
    invalid_key = ((~missing_key) & working["unique_key_numeric"].isna()).fillna(False)

    missing_created = working["created_date"].isna().fillna(False)
    future_created = (
        working["created_date"].notna() & (working["created_date"] > pd.Timestamp.now())
    ).fillna(False)
    closed_before_created = (
        working["created_date"].notna()
        & working["closed_date"].notna()
        & (working["closed_date"] < working["created_date"])
    ).fillna(False)

    # Add reasons in priority order, only when no earlier reason was recorded.
    reject_reason = pd.Series("", index=working.index, dtype="object")

    def add_reason(mask: pd.Series, reason: str) -> None:
        nonlocal reject_reason
        reject_reason = reject_reason.mask(reject_reason.eq("") & mask, reason)

    add_reason(missing_key, "missing_unique_key")
    add_reason(invalid_key, "invalid_unique_key")
    add_reason(missing_created, "missing_created_date")
    add_reason(future_created, "future_created_date")
    add_reason(closed_before_created, "closed_before_created")

    rejected_mask = reject_reason.ne("")
    working = working.copy()
    working["reject_reason"] = reject_reason

    rejected = working[rejected_mask].copy()
    accepted = working[~rejected_mask].copy()
    return accepted, rejected


def deduplicate(accepted: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """
    Keep one row per unique_key, choosing the latest created record.

    The source row number is a final tie-breaker so repeated runs produce the
    same result even if two duplicate records share a created timestamp.
    """
    before = len(accepted)
    accepted = accepted.copy()
    accepted["source_row"] = range(len(accepted))

    accepted = accepted.sort_values(
        ["unique_key_numeric", "created_date", "source_row"]
    )
    accepted = accepted.drop_duplicates(subset=["unique_key_numeric"], keep="last")
    duplicates_removed = before - len(accepted)

    return accepted, duplicates_removed


def add_derived_columns(requests: pd.DataFrame) -> pd.DataFrame:
    """Create status, resolution, SLA, outlier, and time features."""
    result = requests.copy()

    # Status text is more reliable for open/closed labels, but a non-null
    # closed_date always means the request has been closed operationally.
    status_upper = result["status"].astype("string").str.upper().fillna("")
    closed_status = status_upper.str.contains("CLOSED", na=False)
    open_status = status_upper.str.contains(
        "OPEN|IN PROGRESS|ASSIGNED|PENDING|STARTED|UNASSIGNED", na=False
    )

    status_group = pd.Series("Other", index=result.index, dtype="object")
    status_group = status_group.mask(
        result["closed_date"].notna() | closed_status, "Closed"
    )
    # A real closed_date always wins over a status word, so only relabel rows
    # that have no closure timestamp.
    open_mask = result["closed_date"].isna() & ~closed_status & open_status
    status_group = status_group.mask(open_mask, "Open")
    result["status_group"] = status_group

    # Open requests keep a NULL resolution time; otherwise their "age" would
    # be counted as a very long resolution and distort every average.
    resolution = (result["closed_date"] - result["created_date"]).dt.total_seconds()
    result["resolution_hours"] = resolution / 3600.0

    # Nullable boolean: True/False for closed tickets, NULL for open tickets.
    sla_breach = pd.Series(pd.NA, index=result.index, dtype="boolean")
    has_resolution = result["resolution_hours"].notna()
    sla_breach.loc[has_resolution] = (
        result.loc[has_resolution, "resolution_hours"] > config.SLA_HOURS
    )
    result["sla_breach"] = sla_breach

    # Outliers are flagged, not removed: an agency may want to review them.
    percentile_99 = result["resolution_hours"].quantile(0.99)
    if pd.isna(percentile_99):
        result["is_outlier"] = False
    else:
        result["is_outlier"] = (
            result["resolution_hours"] > percentile_99
        ).fillna(False).astype(bool)

    result["created_hour"] = result["created_date"].dt.hour.astype("Int64")
    result["created_weekday"] = result["created_date"].dt.day_name()
    result["is_weekend"] = (result["created_date"].dt.dayofweek >= 5).astype(bool)
    result["created_date_only"] = result["created_date"].dt.strftime("%Y-%m-%d")

    return result


def attach_dimension_keys(
    requests: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Create the three dimensions and attach their integer keys to the facts."""
    agency_dim = build_agency_dimension(requests)
    borough_dim = build_borough_dimension(requests)
    complaint_dim = build_complaint_type_dimension(requests)

    facts = requests.merge(
        agency_dim,
        left_on=["agency", "agency_name"],
        right_on=["agency_code", "agency_name"],
        how="left",
        validate="many_to_one",
    )
    facts = facts.merge(
        borough_dim,
        left_on="borough",
        right_on="borough_name",
        how="left",
        validate="many_to_one",
    )
    facts = facts.merge(
        complaint_dim,
        left_on=["complaint_type", "descriptor"],
        right_on=["complaint_type", "descriptor"],
        how="left",
        validate="many_to_one",
    )

    # These checks make silent row loss impossible. If a lookup failed, the
    # pipeline stops instead of loading NULL foreign keys.
    for key_column in ("agency_id", "borough_id", "complaint_type_id"):
        if facts[key_column].isna().any():
            raise ValueError(f"Dimension lookup failed for {key_column}.")

    return facts, agency_dim, borough_dim, complaint_dim


def clean_weather() -> pd.DataFrame:
    """Flatten Open-Meteo's daily arrays into one row per date."""
    weather_path = config.RAW_DIR / "weather.json"
    if not weather_path.exists():
        raise FileNotFoundError(
            f"{weather_path} not found. Run extract.py first."
        )

    with open(weather_path, "r", encoding="utf-8") as file:
        payload = json.load(file)

    daily = payload.get("daily", {})
    required_fields = [
        "time",
        "temperature_2m_max",
        "temperature_2m_min",
        "precipitation_sum",
    ]
    missing_fields = [field for field in required_fields if field not in daily]
    if missing_fields:
        raise ValueError(f"Weather response missing fields: {missing_fields}")

    weather = pd.DataFrame(
        {
            "weather_date": pd.to_datetime(daily["time"]).strftime("%Y-%m-%d"),
            "temp_max_c": pd.to_numeric(daily["temperature_2m_max"], errors="coerce"),
            "temp_min_c": pd.to_numeric(daily["temperature_2m_min"], errors="coerce"),
            "precipitation_mm": pd.to_numeric(
                daily["precipitation_sum"], errors="coerce"
            ),
        }
    )

    # Open-Meteo returns Celsius and millimetres by default. This check makes
    # that assumption visible if the API ever changes its defaults.
    units = payload.get("daily_units", {})
    if units.get("temperature_2m_max") not in (None, "°C"):
        raise ValueError(f"Expected Celsius weather data, got {units}")

    return weather


def export_outputs(
    facts: pd.DataFrame,
    weather: pd.DataFrame,
    rejected: pd.DataFrame,
    agency_dim: pd.DataFrame,
    borough_dim: pd.DataFrame,
    complaint_dim: pd.DataFrame,
) -> None:
    """Write fact CSVs, dimension CSVs, and the rejects file."""
    config.ensure_directories()

    # Format timestamps as text so pandas does not invent timezone suffixes.
    created_at = facts["created_date"].dt.strftime("%Y-%m-%d %H:%M:%S")
    closed_at = facts["closed_date"].dt.strftime("%Y-%m-%d %H:%M:%S")

    fact_export = pd.DataFrame(
        {
            "unique_key": facts["unique_key_numeric"].astype("int64"),
            "created_at": created_at,
            "closed_at": closed_at,
            "agency_id": facts["agency_id"].astype("int64"),
            "borough_id": facts["borough_id"].astype("int64"),
            "complaint_type_id": facts["complaint_type_id"].astype("int64"),
            "status": facts["status"],
            "status_group": facts["status_group"],
            "open_data_channel_type": facts["open_data_channel_type"],
            "incident_zip": facts["incident_zip"],
            "latitude": facts["latitude"],
            "longitude": facts["longitude"],
            "resolution_hours": facts["resolution_hours"],
            "created_hour": facts["created_hour"],
            "created_weekday": facts["created_weekday"],
            "is_weekend": facts["is_weekend"],
            "sla_breach": facts["sla_breach"],
            "is_outlier": facts["is_outlier"],
            "created_date_only": facts["created_date_only"],
        }
    )
    fact_export.to_csv(config.CLEAN_DIR / "requests_clean.csv", index=False)
    weather.to_csv(config.CLEAN_DIR / "weather_daily.csv", index=False)
    agency_dim.to_csv(config.CLEAN_DIR / "dim_agency.csv", index=False)
    borough_dim.to_csv(config.CLEAN_DIR / "dim_borough.csv", index=False)
    complaint_dim.to_csv(config.CLEAN_DIR / "dim_complaint_type.csv", index=False)

    reject_columns = config.NYC_311_COLUMNS + ["reject_reason"]
    rejected.reindex(columns=reject_columns).to_csv(
        config.REJECTS_DIR / "rejected_requests.csv", index=False
    )


def print_data_quality_report(
    raw: pd.DataFrame,
    rejected: pd.DataFrame,
    clean: pd.DataFrame,
    duplicates_removed: int,
    weather: pd.DataFrame,
) -> None:
    """Print a compact report that is easy to read during a demo."""
    print("\n" + "=" * 72)
    print("DATA QUALITY REPORT")
    print("=" * 72)
    print(f"Raw rows in:              {len(raw):>10,}")
    print(f"Rows rejected:            {len(rejected):>10,}")
    print(f"Duplicates removed:       {duplicates_removed:>10,}")
    print(f"Clean rows out:           {len(clean):>10,}")

    print("\nRejected rows by reason:")
    if len(rejected) == 0:
        print("  (none)")
    else:
        reason_counts = rejected["reject_reason"].value_counts()
        for reason, count in reason_counts.items():
            print(f"  {reason:<28} {count:>10,}")

    print("\nNull counts before vs. after cleaning:")
    null_report = pd.DataFrame(
        {
            "column": config.NYC_311_COLUMNS,
            "nulls_before": [int(raw[column].isna().sum()) for column in config.NYC_311_COLUMNS],
            "nulls_after": [int(clean[column].isna().sum()) for column in config.NYC_311_COLUMNS],
        }
    )
    print(null_report.to_string(index=False))

    print("\nDerived-column nulls after cleaning:")
    derived_columns = ["resolution_hours", "sla_breach", "created_hour"]
    for column in derived_columns:
        print(f"  {column:<28} {int(clean[column].isna().sum()):>10,}")

    print("\nOperational counts:")
    print(f"  Closed requests:          {int((clean['status_group'] == 'Closed').sum()):>10,}")
    print(f"  Open requests kept:       {int((clean['status_group'] == 'Open').sum()):>10,}")
    print(f"  Other status group:       {int((clean['status_group'] == 'Other').sum()):>10,}")
    print(f"  SLA breaches (>72h):      {int((clean['sla_breach'] == True).sum()):>10,}")
    print(f"  Extreme outliers flagged: {int(clean['is_outlier'].sum()):>10,}")

    print("\nWeather null counts:")
    for column in ["weather_date", "temp_max_c", "temp_min_c", "precipitation_mm"]:
        print(f"  {column:<28} {int(weather[column].isna().sum()):>10,}")
    print("=" * 72)


# ---------------------------------------------------------------------------
# Chart generation
# ---------------------------------------------------------------------------
def make_charts(clean: pd.DataFrame, weather: pd.DataFrame) -> None:
    """Create four static PNGs aimed at a non-technical agency audience."""
    config.ensure_directories()
    grid_style = {"linestyle": "--", "alpha": 0.4}

    # 1. Average resolution hours by borough (closed requests only).
    closed = clean[
        clean["closed_date"].notna() & (clean["borough"] != "UNKNOWN")
    ]
    avg_by_borough = (
        closed.groupby("borough")["resolution_hours"].mean().sort_values()
    )
    fig, ax = plt.subplots(figsize=(9, 5))
    bars = ax.barh(avg_by_borough.index, avg_by_borough.values, color="#2563eb")
    ax.set_title("Average 311 Resolution Time by Borough (Closed Requests)")
    ax.set_xlabel("Average resolution time (hours)")
    ax.set_ylabel("Borough")
    ax.grid(axis="x", **grid_style)
    for bar, value in zip(bars, avg_by_borough.values):
        ax.text(
            value,
            bar.get_y() + bar.get_height() / 2,
            f" {value:.1f} h",
            va="center",
            fontsize=9,
        )
    fig.tight_layout()
    fig.savefig(config.CHARTS_DIR / "01_avg_resolution_by_borough.png", dpi=150)
    plt.close(fig)

    # 2. Complaint volume by hour of day, with all 24 hours shown even if empty.
    hourly = clean.groupby("created_hour").size().reindex(range(24), fill_value=0)
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.bar(hourly.index, hourly.values, color="#0f766e")
    ax.set_title("311 Complaints by Hour of Day")
    ax.set_xlabel("Hour of day (0 = midnight, 23 = 11 p.m.)")
    ax.set_ylabel("Number of complaints")
    ax.set_xticks(range(24))
    ax.grid(axis="y", **grid_style)
    fig.tight_layout()
    fig.savefig(config.CHARTS_DIR / "02_complaints_by_hour.png", dpi=150)
    plt.close(fig)

    # 3. Daily complaint trend across the two-month window.
    daily = (
        clean.groupby("created_date_only").size().sort_index().rename("complaint_count")
    )
    daily.index = pd.to_datetime(daily.index)
    fig, ax = plt.subplots(figsize=(11, 5))
    ax.plot(daily.index, daily.values, color="#b45309", linewidth=1.8)
    ax.set_title("Daily 311 Complaint Volume (October–November 2026)")
    ax.set_xlabel("Date")
    ax.set_ylabel("Complaints per day")
    ax.grid(**grid_style)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(config.CHARTS_DIR / "03_daily_complaint_trend.png", dpi=150)
    plt.close(fig)

    # 4. Daily complaints vs. daily maximum temperature.
    weather_for_plot = weather.copy()
    daily_for_plot = pd.DataFrame(
        {
            "weather_date": daily.index.strftime("%Y-%m-%d"),
            "complaint_count": daily.values,
        }
    )
    scatter_data = daily_for_plot.merge(weather_for_plot, on="weather_date", how="inner")
    fig, ax = plt.subplots(figsize=(9, 5))
    ax.scatter(
        scatter_data["temp_max_c"],
        scatter_data["complaint_count"],
        color="#7c3aed",
        alpha=0.7,
        edgecolors="white",
        linewidths=0.5,
    )
    ax.set_title("Daily 311 Complaints vs. Daily Maximum Temperature")
    ax.set_xlabel("Daily maximum temperature (°C)")
    ax.set_ylabel("Complaints per day")
    ax.grid(**grid_style)
    fig.tight_layout()
    fig.savefig(config.CHARTS_DIR / "04_complaints_vs_max_temp.png", dpi=150)
    plt.close(fig)

    print(f"Saved 4 charts to {config.CHARTS_DIR}")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def transform_all() -> None:
    """Run all cleaning, validation, export, and chart steps in order."""
    config.ensure_directories()
    print("Reading raw 311 data...")
    raw = read_raw_requests()

    print("Casting types and standardizing text...")
    working = cast_and_standardize(raw)

    print("Validating rows and separating rejects...")
    accepted, rejected = validate_and_split(working)

    print("Deduplicating on unique_key...")
    accepted, duplicates_removed = deduplicate(accepted)

    print("Adding derived columns...")
    clean = add_derived_columns(accepted)

    print("Cleaning weather data...")
    weather = clean_weather()

    print("Building dimensions and attaching foreign keys...")
    facts, agency_dim, borough_dim, complaint_dim = attach_dimension_keys(clean)

    print("Exporting CSV files...")
    export_outputs(
        facts,
        weather,
        rejected,
        agency_dim,
        borough_dim,
        complaint_dim,
    )

    print_data_quality_report(
        raw, rejected, facts, duplicates_removed, weather
    )
    make_charts(facts, weather)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Clean raw NYC 311 and weather data and build CSV outputs."
    )
    parser.parse_args()
    transform_all()


if __name__ == "__main__":
    main()
