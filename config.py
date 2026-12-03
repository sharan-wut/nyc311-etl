"""
Central configuration for the NYC 311 + weather ETL pipeline.

Everything that a student or grader might want to change lives here:
the date window, file locations, the NYC bounding box, and the SLA
threshold. Keeping these values in one place makes the pipeline easy
to re-run for a different time period.
"""

from pathlib import Path
import os

from dotenv import load_dotenv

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
# Credentials
# ---------------------------------------------------------------------------
# load_dotenv reads the .env file in the project folder. We never hard-code
# the NYC app token; a blank token is allowed (the API is slower and may
# rate-limit sooner, so extract.py prints a warning).
load_dotenv(BASE_DIR / ".env")
NYC_APP_TOKEN = os.getenv("NYC_APP_TOKEN", "").strip()

# Postgres connection values are read from .env as well. They are stored as
# a dictionary so load.py can pass them straight to psycopg2.connect(**...).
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
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"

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

# Open-Meteo needs one fixed point; Midtown Manhattan is a reasonable proxy
# for the whole city for a first-pass weather comparison.
NYC_LATITUDE = 40.7128
NYC_LONGITUDE = -74.0060
NYC_TIMEZONE = "America/New_York"
WEATHER_DAILY_VARIABLES = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
]


def ensure_directories() -> None:
    """Create every output directory the pipeline needs."""
    for directory in (RAW_DIR, CLEAN_DIR, REJECTS_DIR, CHARTS_DIR):
        directory.mkdir(parents=True, exist_ok=True)
