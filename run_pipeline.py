"""
run_pipeline.py -- Run the complete ETL pipeline in order.

Usage:
    python run_pipeline.py            # reuse raw files if they exist
    python run_pipeline.py --force    # download fresh API data first
"""

import argparse
import time

import config
import extract
import load
import transform


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the NYC 311 ETL pipeline.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download raw API data before transforming and loading.",
    )
    args = parser.parse_args()

    config.ensure_directories()
    pipeline_start = time.perf_counter()

    print("\n" + "#" * 72)
    print("# STAGE 1: EXTRACT RAW DATA")
    print("#" * 72)
    stage_start = time.perf_counter()
    extract.extract_all(force=args.force)
    print(f"Stage 1 finished in {time.perf_counter() - stage_start:.1f} seconds.")

    print("\n" + "#" * 72)
    print("# STAGE 2: TRANSFORM, VALIDATE, EXPORT, CHART")
    print("#" * 72)
    stage_start = time.perf_counter()
    transform.transform_all()
    print(f"Stage 2 finished in {time.perf_counter() - stage_start:.1f} seconds.")

    print("\n" + "#" * 72)
    print("# STAGE 3: LOAD INTO POSTGRESQL")
    print("#" * 72)
    stage_start = time.perf_counter()
    load.load_all()
    print(f"Stage 3 finished in {time.perf_counter() - stage_start:.1f} seconds.")

    print(
        f"\nPipeline complete in {time.perf_counter() - pipeline_start:.1f} seconds."
    )
    print("Next step: run queries.sql in psql or your SQL client.")


if __name__ == "__main__":
    main()
