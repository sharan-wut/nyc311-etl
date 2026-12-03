"""
Central configuration for the NYC 311 ETL pipeline.

Everything that a student or grader might want to change lives here:
the date window, file locations, the NYC bounding box, and the SLA
threshold. Keeping these values in one place makes the pipeline easy
to re-run for a different time period.

The NYC 311 Socrata endpoint is public and works without an API key.
PostgreSQL connection values are read from environment variables so no
credential file is required by the project.
"""

from pathlib import Path
import os

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
CLEAN_DIR = DATA_DIR / "clean"
REJECTS_DIR = DATA_DIR / "rejects"
CHARTS_DIR = BASE_DIR / "charts"

# ---------------------------------------------------------------------------
# PostgreSQL connection
# ---------------------------------------------------------------------------
# Set these environment variables if your local database is different from
# the defaults below. No .env file is needed.
PG_CONFIG = {
    "host": os.getenv("PGHOST", "localhost"),
    "port": os.getenv("PGPORT", "5432"),
    "dbname": os.getenv("PGDATABASE", "postgres"),
    "user": os.getenv("PGUSER", "postgres"),
    "password": os.getenv("PGPASSWORD", ""),
}

# ---------------------------------------------------------------------------
# Business rules
# ---------------------------------------------------------------------------
# The two-month study window requested by the agency.
START_DATE = "2026-10-01"
END_DATE = "2026-11-30"  # inclusive

# A closed 311 request that takes longer than this is considered an SLA breach.
SLA_HOURS = 72

# Rough bounding box around New York City. Coordinates outside this box are
# almost certainly bad geocodes; we null them out rather than dropping the
# request, because borough/agency counts are still useful.
NYC_LAT_MIN = 40.47
NYC_LAT_MAX = 40.92
NYC_LON_MIN = -74.26
NYC_LON_MAX = -73.70

# ---------------------------------------------------------------------------
# API settings
# ---------------------------------------------------------------------------
NYC_311_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"

# The Socrata API returns at most this many rows per request for our account.
PAGE_LIMIT = 50000

# Only these columns are needed; asking for fewer columns keeps the download
# small and makes the later cleaning code explicit.
NYC_311_COLUMNS = [
    "unique_key",
    "created_date",
    "closed_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "status",
    "borough",
    "incident_zip",
    "latitude",
    "longitude",
    "open_data_channel_type",
]


def ensure_directories() -> None:
    """Create every output directory the pipeline needs."""
    for directory in (RAW_DIR, CLEAN_DIR, REJECTS_DIR, CHARTS_DIR):
        directory.mkdir(parents=True, exist_ok=True)
