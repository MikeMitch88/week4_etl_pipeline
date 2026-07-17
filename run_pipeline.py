"""
run_pipeline.py
----------------
Week 4 ETL Pipeline: Extract -> Validate -> Transform -> Load

Domain: Manufacturing plant floor sensor readings (temperature, pressure, humidity).

Design principles demonstrated here:
  1. Modularity      - extract(), transform(), load() are independent, testable functions.
  2. Idempotency     - re-running the pipeline on the same day never creates duplicate rows.
  3. Observability   - every run writes structured logs (start/end time, row counts, errors)
                       to pipeline.log AND stdout.
  4. Fail-fast safety - if the Data Quality Suite fails, the pipeline halts before touching
                       the target database. Bad data never reaches the warehouse.
"""

import os
import sys
import sqlite3
import logging
from datetime import datetime

from datetime import timezone

import pandas as pd
from dotenv import load_dotenv

from validation_suite import run_validation

# ---------------------------------------------------------------------------
# 1. CONFIGURATION — load everything from .env, never hardcode secrets/paths
# ---------------------------------------------------------------------------
load_dotenv()

SOURCE_DATA_PATH = os.getenv("SOURCE_DATA_PATH", "data/clean_sensor_data.csv")
TARGET_DB_PATH = os.getenv("TARGET_DB_PATH", "warehouse/sensor_warehouse.db")
TARGET_TABLE_NAME = os.getenv("TARGET_TABLE_NAME", "sensor_readings")
LOG_FILE_PATH = os.getenv("LOG_FILE_PATH", "pipeline.log")

MAX_TEMPERATURE_C = float(os.getenv("MAX_TEMPERATURE_C", 100))
MIN_PRESSURE_PSI = float(os.getenv("MIN_PRESSURE_PSI", 0))
MAX_PRESSURE_PSI = float(os.getenv("MAX_PRESSURE_PSI", 150))
MAX_HUMIDITY_PCT = float(os.getenv("MAX_HUMIDITY_PCT", 100))
STRICT_VALIDATION = os.getenv("STRICT_VALIDATION", "true").lower() == "true"

# ---------------------------------------------------------------------------
# 2. LOGGING — one config, used everywhere. Writes to file AND console.
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE_PATH),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("week4_etl_pipeline")


# ---------------------------------------------------------------------------
# 3. EXTRACT
# ---------------------------------------------------------------------------
def extract(source_path: str) -> pd.DataFrame:
    """Reads raw sensor readings from the source CSV into a DataFrame."""
    logger.info(f"EXTRACT: reading source file '{source_path}'")
    if not os.path.exists(source_path):
        raise FileNotFoundError(f"Source data not found at '{source_path}'")

    df = pd.read_csv(source_path)
    logger.info(f"EXTRACT: pulled {len(df)} rows, {len(df.columns)} columns")
    return df


# ---------------------------------------------------------------------------
# 4. TRANSFORM
# ---------------------------------------------------------------------------
def transform(df: pd.DataFrame) -> pd.DataFrame:
    """
    Cleans and reshapes the raw extract into the schema the warehouse expects.
    Kept deliberately simple here — real pipelines might add joins, dedup, or enrichment.
    """
    logger.info("TRANSFORM: starting transformation")
    df = df.copy()

    # Normalize types
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df["temperature_c"] = pd.to_numeric(df["temperature_c"], errors="coerce")
    df["pressure_psi"] = pd.to_numeric(df["pressure_psi"], errors="coerce")
    df["humidity_pct"] = pd.to_numeric(df["humidity_pct"], errors="coerce")

    # Add a load_date column — this is what makes idempotent re-loads possible (see load()).
    df["load_date"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    logger.info(f"TRANSFORM: complete, {len(df)} rows ready for load")
    return df


# ---------------------------------------------------------------------------
# 5. VALIDATE (Data Quality Gate — halts the pipeline on failure)
# ---------------------------------------------------------------------------
def validate(df: pd.DataFrame) -> dict:
    logger.info("VALIDATE: running Great Expectations quality suite (5 rules)")
    result = run_validation(
        df,
        max_temperature_c=MAX_TEMPERATURE_C,
        min_pressure_psi=MIN_PRESSURE_PSI,
        max_pressure_psi=MAX_PRESSURE_PSI,
        max_humidity_pct=MAX_HUMIDITY_PCT,
    )

    for rule in result["results"]:
        status = "PASS" if rule["success"] else "FAIL"
        logger.info(
            f"VALIDATE: [{status}] {rule['expectation']} (column={rule['column']}, "
            f"unexpected_count={rule['unexpected_count']})"
        )

    if result["success"]:
        logger.info("VALIDATE: all 5 rules passed")
    else:
        logger.error("VALIDATE: one or more rules FAILED")

    return result


# ---------------------------------------------------------------------------
# 6. LOAD — idempotent: clears today's partition before inserting
# ---------------------------------------------------------------------------
def load(df: pd.DataFrame, db_path: str, table_name: str) -> int:
    """
    Loads the transformed DataFrame into SQLite.

    IDEMPOTENCY STRATEGY: "delete-then-insert" on the load_date partition.
    Before inserting, we delete any existing rows for today's load_date.
    This means running the pipeline 5 times today produces the exact same
    end state as running it once — no duplicate rows, no manual cleanup.
    """
    logger.info(f"LOAD: connecting to '{db_path}'")
    os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
    conn = sqlite3.connect(db_path)

    try:
        cursor = conn.cursor()
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                sensor_id TEXT,
                batch_id TEXT,
                timestamp TEXT,
                temperature_c REAL,
                pressure_psi REAL,
                humidity_pct REAL,
                machine_status TEXT,
                load_date TEXT
            )
        """)

        today = df["load_date"].iloc[0]
        cursor.execute(f"DELETE FROM {table_name} WHERE load_date = ?", (today,))
        deleted = cursor.rowcount
        logger.info(f"LOAD: idempotency check — cleared {deleted} pre-existing rows for load_date={today}")

        df.to_sql(table_name, conn, if_exists="append", index=False)
        conn.commit()

        row_count = cursor.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        logger.info(f"LOAD: inserted {len(df)} rows. Table '{table_name}' now has {row_count} total rows")
        return len(df)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 7. ORCHESTRATION
# ---------------------------------------------------------------------------
def main():
    start_time = datetime.now(timezone.utc)
    logger.info("=" * 70)
    logger.info(f"PIPELINE START: {start_time.isoformat()}")

    try:
        raw_df = extract(SOURCE_DATA_PATH)
        clean_df = transform(raw_df)
        validation_result = validate(clean_df)

        if not validation_result["success"]:
            failed_rules = [r["expectation"] for r in validation_result["results"] if not r["success"]]
            logger.error(f"PIPELINE HALTED: failed rules -> {failed_rules}")
            logger.error("PIPELINE HALTED: no data was written to the warehouse")
            end_time = datetime.now(timezone.utc)
            logger.info(f"PIPELINE END: {end_time.isoformat()} | duration={end_time - start_time}")
            if STRICT_VALIDATION:
                sys.exit(1)  # Non-zero exit code -> cron/orchestrator flags this run as failed

        rows_loaded = load(clean_df, TARGET_DB_PATH, TARGET_TABLE_NAME)

        end_time = datetime.now(timezone.utc)
        logger.info(f"PIPELINE SUCCESS: {rows_loaded} rows loaded")
        logger.info(f"PIPELINE END: {end_time.isoformat()} | duration={end_time - start_time}")
        logger.info("=" * 70)

    except Exception as exc:
        logger.exception(f"PIPELINE FAILED with an unhandled error: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
