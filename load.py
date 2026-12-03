"""
load.py -- Stage 3 of the NYC 311 ETL pipeline.

Recreates the star schema and bulk-loads the cleaned CSV files into Postgres.
We use COPY instead of thousands of INSERT statements because COPY streams
the file directly into PostgreSQL and is dramatically faster for fact tables.
"""

import io
from pathlib import Path

import psycopg2

import config

# Load order matters: dimension tables must exist before the fact tables that
# reference them. Each tuple is (table name, ordered CSV columns, file name).
TABLES_TO_LOAD = [
    (
        "dim_agency",
        ["agency_id", "agency_code", "agency_name"],
        "dim_agency.csv",
    ),
    (
        "dim_borough",
        ["borough_id", "borough_name"],
        "dim_borough.csv",
    ),
    (
        "dim_complaint_type",
        ["complaint_type_id", "complaint_type", "descriptor"],
        "dim_complaint_type.csv",
    ),
    (
        "fact_requests",
        [
            "unique_key",
            "created_at",
            "closed_at",
            "agency_id",
            "borough_id",
            "complaint_type_id",
            "status",
            "status_group",
            "open_data_channel_type",
            "incident_zip",
            "latitude",
            "longitude",
            "resolution_hours",
            "created_hour",
            "created_weekday",
            "is_weekend",
            "sla_breach",
            "is_outlier",
            "created_date_only",
        ],
        "requests_clean.csv",
    ),
    (
        "fact_weather_daily",
        ["weather_date", "temp_max_c", "temp_min_c", "precipitation_mm"],
        "weather_daily.csv",
    ),
]


def check_input_files() -> None:
    """Fail early with a helpful message if transform.py has not been run."""
    missing = [
        file_name
        for _, _, file_name in TABLES_TO_LOAD
        if not (config.CLEAN_DIR / file_name).exists()
    ]
    if missing:
        raise FileNotFoundError(
            "Missing clean CSV files: "
            + ", ".join(missing)
            + ". Run transform.py first."
        )


def run_schema(cur) -> None:
    """Execute schema.sql so the load always starts from an empty schema."""
    schema_path = config.BASE_DIR / "schema.sql"
    if not schema_path.exists():
        raise FileNotFoundError(f"{schema_path} not found.")

    print("Recreating tables from schema.sql...")
    cur.execute(schema_path.read_text(encoding="utf-8"))


def copy_csv(cur, table_name: str, columns: list[str], file_path: Path) -> None:
    """Bulk-load one CSV with COPY ... FROM STDIN WITH CSV HEADER."""
    csv_text = file_path.read_text(encoding="utf-8")
    buffer = io.StringIO(csv_text)

    column_list = ", ".join(columns)
    copy_sql = (
        f"COPY {table_name} ({column_list}) "
        "FROM STDIN WITH CSV HEADER"
    )
    cur.copy_expert(copy_sql, buffer)
    print(f"Loaded {file_path.name} into {table_name}.")


def print_table_counts(cur) -> None:
    """Read exact row counts back from Postgres to verify the load."""
    print("\nPostgreSQL row counts:")
    print("-" * 40)
    for table_name, _, _ in TABLES_TO_LOAD:
        cur.execute(f"SELECT COUNT(*) FROM {table_name}")
        count = cur.fetchone()[0]
        print(f"{table_name:<22} {count:>12,}")
    print("-" * 40)


def load_all() -> None:
    """Connect, rebuild the schema, bulk-load all CSVs, and verify counts."""
    check_input_files()

    print(
        "Connecting to PostgreSQL at "
        f"{config.PG_CONFIG['host']}:{config.PG_CONFIG['port']} "
        f"database={config.PG_CONFIG['dbname']}..."
    )

    connection = psycopg2.connect(**config.PG_CONFIG)
    try:
        with connection:  # commits on success, rolls back on an exception
            with connection.cursor() as cur:
                cur.execute("SET client_encoding TO 'UTF8'")
                run_schema(cur)

                for table_name, columns, file_name in TABLES_TO_LOAD:
                    file_path = config.CLEAN_DIR / file_name
                    copy_csv(cur, table_name, columns, file_path)

                print_table_counts(cur)
    finally:
        connection.close()

    print("Load complete.")


def main() -> None:
    load_all()


if __name__ == "__main__":
    main()
