"""
extract.py -- Stage 1 of the NYC 311 ETL pipeline.

Downloads two real APIs and stores their responses exactly as received:

1. NYC 311 Service Requests (Socrata), paginated 50,000 rows at a time.
2. Open-Meteo daily weather for the same date window.

The raw JSON files are the pipeline's "source of truth". Transformation can
be re-run without touching the network, which is important while developing
and demonstrating the project.
"""

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import config


def build_session() -> requests.Session:
    """
    Create a requests Session with automatic retries and exponential backoff.

    Why: public APIs occasionally return 429 (too many requests) or a 5xx
    server error. Retrying automatically makes the download reliable without
    adding complicated retry code around every single request.
    """
    retry_policy = Retry(
        total=6,  # maximum number of retry attempts
        backoff_factor=2,  # sleeps 2, 4, 8, ... seconds between attempts
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,  # obey the server's Retry-After header
    )

    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry_policy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "nyc311-etl-course-project/1.0"})

    if config.NYC_APP_TOKEN:
        # The token is sent as a header, never placed in the URL or the code.
        session.headers.update({"X-App-Token": config.NYC_APP_TOKEN})
    else:
        print(
            "WARNING: NYC_APP_TOKEN is blank. Running without an app token; "
            "the API may be slower and rate-limit sooner."
        )

    return session


def count_rows_in_file(path: Path) -> int:
    """Return how many records are stored in one raw JSON page."""
    with open(path, "r", encoding="utf-8") as file:
        data = json.load(file)
    return len(data) if isinstance(data, list) else 0


def fetch_311_page(session: requests.Session, offset: int) -> tuple[bytes, int]:
    """
    Fetch one page of 311 requests and return (raw bytes, row count).

    The $order clause is critical for pagination. Without a stable order,
    the database could return rows in a different order on each request,
    causing some rows to be duplicated and others to be skipped.
    """
    # Use an exclusive upper bound at midnight on the day after END_DATE so
    # records from the final day (including fractional seconds) are included.
    end_exclusive = (
        datetime.strptime(config.END_DATE, "%Y-%m-%d") + timedelta(days=1)
    ).strftime("%Y-%m-%dT00:00:00")

    params = {
        "$select": ",".join(config.NYC_311_COLUMNS),
        "$where": (
            f"created_date >= '{config.START_DATE}T00:00:00' "
            f"AND created_date < '{end_exclusive}'"
        ),
        "$order": "created_date, unique_key",
        "$limit": config.PAGE_LIMIT,
        "$offset": offset,
    }

    response = session.get(config.NYC_311_URL, params=params, timeout=(15, 180))
    response.raise_for_status()
    rows = response.json()

    if not isinstance(rows, list):
        raise ValueError(f"Unexpected 311 API response: {str(rows)[:300]}")

    return response.content, len(rows)


def extract_311(session: requests.Session, force: bool = False) -> None:
    """Download every 311 page, resuming a partial download when possible."""
    config.ensure_directories()
    existing_pages = sorted(config.RAW_DIR.glob("311_page_*.json"))

    if force:
        for page_path in existing_pages:
            page_path.unlink()
        existing_pages = []
        print("--force supplied: deleted existing raw 311 pages.")

    # Resume if the last saved page was completely full. If it had fewer than
    # PAGE_LIMIT rows, the previous run reached the end of the data.
    if existing_pages:
        rows_in_last_page = count_rows_in_file(existing_pages[-1])
        if rows_in_last_page < config.PAGE_LIMIT:
            print(
                f"Raw 311 data already exists ({len(existing_pages)} page files). "
                "Skipping 311 download."
            )
            return

        offset = sum(count_rows_in_file(path) for path in existing_pages)
        page_number = len(existing_pages) + 1
        print(
            f"Resuming 311 download at offset {offset:,} "
            f"(page {page_number:04d})."
        )
    else:
        offset = 0
        page_number = 1
        print("Starting NYC 311 download...")

    total_rows = offset

    while True:
        raw_bytes, row_count = fetch_311_page(session, offset)

        page_path = config.RAW_DIR / f"311_page_{page_number:04d}.json"
        page_path.write_bytes(raw_bytes)  # save the API response untouched

        total_rows += row_count
        print(
            f"Page {page_number:04d}: {row_count:,} rows fetched "
            f"| running total {total_rows:,}"
        )

        # The API returns fewer than the limit only on the final page.
        if row_count < config.PAGE_LIMIT:
            break

        offset += row_count
        page_number += 1

    print(f"Finished 311 download: {total_rows:,} raw rows in {page_number} pages.")


def fetch_weather(session: requests.Session) -> None:
    """Download the Open-Meteo daily archive response as untouched JSON."""
    params = {
        "latitude": config.NYC_LATITUDE,
        "longitude": config.NYC_LONGITUDE,
        "timezone": config.NYC_TIMEZONE,
        "start_date": config.START_DATE,
        "end_date": config.END_DATE,
        "daily": ",".join(config.WEATHER_DAILY_VARIABLES),
    }

    response = session.get(config.WEATHER_URL, params=params, timeout=(15, 60))
    response.raise_for_status()
    weather_path = config.RAW_DIR / "weather.json"
    weather_path.write_bytes(response.content)

    payload = response.json()
    day_count = len(payload.get("daily", {}).get("time", []))
    print(f"Saved weather data for {day_count} days to {weather_path.name}.")


def extract_weather(session: requests.Session, force: bool = False) -> None:
    """Download weather unless a saved raw file already exists."""
    config.ensure_directories()
    weather_path = config.RAW_DIR / "weather.json"

    if weather_path.exists() and not force:
        print("Raw weather data already exists. Skipping weather download.")
        return

    print("Starting Open-Meteo weather download...")
    fetch_weather(session)


def extract_all(force: bool = False) -> None:
    """Run both extraction steps with a single shared HTTP session."""
    session = build_session()
    extract_311(session, force=force)
    extract_weather(session, force=force)


def main() -> None:
    parser = argparse.ArgumentParser(description="Download raw NYC 311 and weather data.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Delete existing raw files and download fresh copies.",
    )
    args = parser.parse_args()
    extract_all(force=args.force)


if __name__ == "__main__":
    main()
