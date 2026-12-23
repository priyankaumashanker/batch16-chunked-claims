#######################################################################################################################################
#  Script Name   : chunked_claims_processor.py                      
#  Objective     : Process large prescription claims files in memory-safe chunks by performing data cleaning,  
#                  validation, quarantine, sales aggregation and database loading with record reconciliation and  
#                  memory usage monitoring.                         
#  Created By    : Priyanka U                                       
#  Created Date  : 24.12.2026                                       
#  Modified By   :                                                  
#  Modified Date :    
#  Comments      : Input: data/incoming/wholesaler_claims_250k.csv (generated using generate_sample_claims.py)
#                         config/settings.ini   
#                         sql/create_claims_summary_table.sql
#
#                  Execution: Run from the project root directory: py src/chunked_claims_processor.py 
#
#                  Output: 1. output/quarantined_claims.csv - Stores rejected records with their rejection reasons.
#                          2. Database table: stg_claims_territory_summary - Stores aggregated sales figures by territory and drug code.
#                          3. logs/chunked_processor.log - Stores processing steps, reconciliation and performance details.
########################################################################################################################################

# Pseudocode:
#   1. Import libraries and load configuration settings.
#   2. Initialize logging, directories, timer and memory tracking.
#   3. Connect to the database and create the summary table.
#   4. Read the input CSV in chunks using a generator.
#   5. Clean and validate records, separating valid and rejected rows.
#   6. Save rejected records and aggregate valid sales data.
#   7. Load the consolidated summary into the database.
#   8. Reconcile record counts and report execution time and peak memory.


# ====================================================================
# IMPORTS
# ====================================================================
import configparser
import logging
import math
import sys
import time
import tracemalloc

from collections.abc import Iterator
from datetime import datetime
from pathlib import Path

# pandas handles CSV data and chunk processing
# SQLAlchemy manages database connections and SQL execution
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine
from sqlalchemy.exc import OperationalError


# ====================================================================
# SECTION 1: CONSTANTS
# ====================================================================

# Get the project root directory to build file paths
ROOT = Path(__file__).resolve().parents[1]

# Name of the database table where summarized results are stored
TABLE = "stg_claims_territory_summary"

# Columns used to group sales data
KEYS = ["territory", "drug_code"]


# ====================================================================
# PART A: CONFIGURATION, LOGGING AND DATABASE SETUP
# ====================================================================

# ---- A.1 Load configuration ----------------------------------------

def load_config() -> configparser.ConfigParser:
    """Load application settings from the INI configuration file."""

    # Create a configuration parser and read settings.ini
    config = configparser.ConfigParser()
    config.read(ROOT / "config/settings.ini")

    return config


def get_path(config: configparser.ConfigParser, key: str,
             fallback: str) -> Path:
    """Build the complete file path using configuration settings."""

    # Read the configured path; use the fallback if the key is missing
    return ROOT / config.get("paths", key, fallback=fallback)


# ---- A.2 Logging setup ---------------------------------------------

def setup_logging(log_file: Path) -> None:
    """Configure logging to display messages on screen and in a file."""

    # INFO records normal progress; WARNING records potential issues
    # Both handlers receive the same timestamp and message format
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(log_file, mode="w", encoding="utf-8")
        ]
    )


# ---- A.3 Database initialization -----------------------------------

def init_database(config: configparser.ConfigParser,
                  sql_file: Path) -> Engine:
    """Connect to PostgreSQL or use SQLite as a fallback."""

    # Read database connection details from settings.ini
    db = "database"

    # Create the PostgreSQL connection URL using configuration values
    # URL.create safely handles special characters in passwords
    url = URL.create(
        "postgresql+psycopg2",
        username=config.get(db, "user", fallback="pharma_admin"),
        password=config.get(db, "password", fallback=""),
        host=config.get(db, "host", fallback="localhost"),
        port=config.getint(db, "port", fallback=5432),
        database=config.get(db, "dbname", fallback="pharma_ops_db"),
    )

    engine = create_engine(url)

    # Test whether PostgreSQL is accessible
    try:
        with engine.connect():
            pass

    # Use SQLite if PostgreSQL connection is unavailable
    except OperationalError:
        logging.warning(
            "PostgreSQL unavailable, using SQLite fallback: data/pharma_ops.db"
        )
        engine = create_engine(f"sqlite:///{ROOT / 'data/pharma_ops.db'}")

    # Execute the SQL file to create the summary table if it does not exist
    with engine.begin() as conn:
        conn.execute(text(sql_file.read_text(encoding="utf-8")))

    return engine


# ====================================================================
# PART B: GENERATOR-BASED CHUNKED READER
# ====================================================================

def stream_claims_chunks(
    csv_path: Path, chunk_size: int
) -> Iterator[tuple[int, pd.DataFrame]]:
    """Read the CSV in batches and yield one chunk at a time."""

    # Read the CSV in fixed-size chunks instead of loading the entire file
    # Read values as strings so that cleaning controls the data types
    reader = pd.read_csv(
        csv_path,
        chunksize=chunk_size,
        dtype=str,
        keep_default_na=False
    )

    # Automatically close the reader after processing
    with reader:

        # Assign a sequential batch number starting from 1
        for chunk_index, chunk_df in enumerate(reader, start=1):

            # Yield one chunk and pause until the next chunk is requested
            yield chunk_index, chunk_df


# ====================================================================
# PART C: CLEANING, VALIDATION AND QUARANTINE
# ====================================================================

def clean_and_validate(
    chunk: pd.DataFrame,
    valid_territories: set[str],
    max_rebate: float
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Clean one chunk and separate valid and rejected records."""

    # ---- C.1 Normalize text fields ---------------------------------

    # Remove leading/trailing spaces and convert text to uppercase
    # Example: " north " becomes "NORTH"
    for column in KEYS:
        chunk[column] = chunk[column].str.strip().str.upper()

    # ---- C.2 Handle missing values ---------------------------------

    # Treat blank rebate percentages as 0%
    chunk["rebate_pct"] = (
        chunk["rebate_pct"].str.strip().replace("", "0")
    )

    # ---- C.3 Convert data types ------------------------------------

    # Convert quantities into integers and prices/rebates into decimals
    chunk["vials_qty"] = pd.to_numeric(
        chunk["vials_qty"]
    ).astype("int64")

    chunk["unit_price_usd"] = pd.to_numeric(
        chunk["unit_price_usd"]
    ).astype("float64")

    chunk["rebate_pct"] = pd.to_numeric(
        chunk["rebate_pct"]
    ).astype("float64")

    # ---- C.4 Apply validation rules --------------------------------

    # Identify records that violate business rules
    bad_qty = chunk["vials_qty"] <= 0

    bad_rebate = (
        (chunk["rebate_pct"] < 0) |
        (chunk["rebate_pct"] > max_rebate)
    )

    bad_territory = ~chunk["territory"].isin(valid_territories)

    # Create a column to store the rejection reason
    chunk["rejection_reason"] = ""

    # Assign a rejection reason to invalid records
    # If multiple rules fail, the last assignment takes priority
    chunk.loc[bad_territory, "rejection_reason"] = "INVALID_TERRITORY"
    chunk.loc[bad_rebate, "rejection_reason"] = "REBATE_OUT_OF_RANGE"
    chunk.loc[bad_qty, "rejection_reason"] = "INVALID_QTY"

    # ---- C.5 Separate valid and rejected records -------------------

    # Identify records having a rejection reason
    rejected_mask = chunk["rejection_reason"] != ""

    # Keep records without rejection reasons for further processing
    valid = chunk[~rejected_mask].drop(columns="rejection_reason")

    # Return valid records and rejected records separately
    return valid, chunk[rejected_mask]


# ====================================================================
# PART D: AGGREGATION AND DATABASE LOAD
# ====================================================================

# ---- D.1 Calculate sales and group records -------------------------

def aggregate_chunk(valid: pd.DataFrame) -> pd.DataFrame:
    """Calculate sales figures and group them by territory and drug."""

    # Calculate gross sales = quantity x unit price
    gross = valid["vials_qty"] * valid["unit_price_usd"]

    # Calculate net sales after deducting the rebate percentage
    valid = valid.assign(
        gross_sales_usd=gross,
        net_sales_usd=gross * (1 - valid["rebate_pct"] / 100.0),
    )

    # Group records by territory and drug code
    # Calculate claim count, total vials and total sales
    return valid.groupby(KEYS).agg(
        claim_count=("claim_id", "size"),
        total_vials=("vials_qty", "sum"),
        gross_sales_usd=("gross_sales_usd", "sum"),
        net_sales_usd=("net_sales_usd", "sum"),
    )


# ---- D.2 Load summary into database -------------------------------

def load_summary(engine: Engine, summary: pd.DataFrame) -> None:
    """Replace existing summary data with the newly aggregated results."""

    # Convert grouped indexes back into normal columns
    # Round monetary values to two decimal places
    records = summary.reset_index().round(
        {"gross_sales_usd": 2, "net_sales_usd": 2}
    )

    # Use DELETE for SQLite and TRUNCATE for PostgreSQL
    clear = (
        "DELETE FROM"
        if engine.dialect.name == "sqlite"
        else "TRUNCATE TABLE"
    )

    # Perform deletion and insertion within one transaction
    # If insertion fails, the deletion is rolled back
    with engine.begin() as conn:

        conn.execute(text(f"{clear} {TABLE}"))

        # Append the summarized records into the existing table
        records.to_sql(
            TABLE,
            conn,
            if_exists="append",
            index=False
        )


# ====================================================================
# MAIN PIPELINE: EXECUTE ALL PROCESSING STEPS
# ====================================================================

def main() -> None:
    """Execute the complete memory-safe claims processing pipeline."""

    # ---- Step 1: Configuration and logging setup -------------------

    # Load configuration settings
    config = load_config()

    # Read input, quarantine, SQL and log file paths
    input_csv = get_path(
        config, "input_csv",
        "data/incoming/wholesaler_claims_250k.csv"
    )

    quarantine_csv = get_path(
        config, "quarantine_csv",
        "output/quarantined_claims.csv"
    )

    sql_file = get_path(
        config, "sql_init_file",
        "sql/create_claims_summary_table.sql"
    )

    log_file = get_path(
        config, "log_file",
        "logs/chunked_processor.log"
    )

    # Create required directories if they do not already exist
    for folder in (
        input_csv.parent,
        quarantine_csv.parent,
        log_file.parent
    ):
        folder.mkdir(parents=True, exist_ok=True)

    # Configure logging to both console and log file
    setup_logging(log_file)

    logging.info(
        "%s started at %s",
        Path(__file__).name,
        datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    )

    logging.info(
        "Step 1 started: Read settings, create folders and start logging"
    )

    # Read processing parameters from the configuration file
    chunk_size = config.getint(
        "processing", "chunk_size", fallback=10000
    )

    max_rebate = config.getfloat(
        "processing", "max_rebate_pct", fallback=25.0
    )

    territories = config.get(
        "processing",
        "valid_territories",
        fallback="NORTH,SOUTH,EAST,WEST"
    )

    # Convert comma-separated territories into a set for validation
    valid_territories = {
        name.strip().upper() for name in territories.split(",")
    }

    logging.info("Step 1 successfully completed")

    # ---- Start timer and memory tracking ---------------------------

    # Start tracking memory allocations
    tracemalloc.start()

    # Record the starting time for performance measurement
    start_time = time.perf_counter()

    # ---- Step 2: Database initialization ---------------------------

    logging.info("Step 2 started: Create the target summary table")

    # Establish database connection and initialize the target table
    engine = init_database(config, sql_file)

    logging.info("Step 2 successfully completed")

    # ---- Step 3: Chunk processing ----------------------------------

    logging.info("Step 3 started: Read, clean, validate and process CSV chunks")

    # Remove the previous quarantine file to avoid mixing old and new data
    quarantine_csv.unlink(missing_ok=True)

    # Calculate the total number of chunks for progress logging
    # Read the file line by line instead of loading it into memory
    with input_csv.open(encoding="utf-8") as handle:
        total_chunks = math.ceil(
            (sum(1 for _ in handle) - 1) / chunk_size
        )

    # Maintain only aggregated results and record counts between chunks
    summary = None
    total_rows = total_valid = total_rejected = 0

    # Write the quarantine CSV header only during the first write
    write_header = True

    # Read and process one chunk at a time using the generator
    for index, chunk in stream_claims_chunks(input_csv, chunk_size):

        # Clean records and separate valid and rejected rows
        valid, rejected = clean_and_validate(
            chunk, valid_territories, max_rebate
        )

        # Append rejected records directly to the quarantine file
        # Write the header only during the first quarantine write
        if not rejected.empty:
            rejected.to_csv(
                quarantine_csv,
                mode="a",
                header=write_header,
                index=False
            )

            write_header = False

        # Calculate sales and aggregate valid records in the current chunk
        chunk_totals = aggregate_chunk(valid)

        # Merge current chunk totals with previously accumulated totals
        # Only summarized values are retained, not the original raw chunks
        summary = (
            chunk_totals
            if summary is None
            else pd.concat([summary, chunk_totals])
            .groupby(level=KEYS).sum()
        )

        # Update source, valid and rejected record counts
        total_rows += len(chunk)
        total_valid += len(valid)
        total_rejected += len(rejected)

        # Log processing details for each chunk
        logging.info(
            "Chunk %d/%d | rows=%d | valid=%d | quarantined=%d",
            index, total_chunks, len(chunk), len(valid), len(rejected)
        )

    logging.info("Step 3 successfully completed")

    # Stop processing if the input CSV contains no data records
    if summary is None:
        raise ValueError(f"No data rows found in {input_csv}")

    # ---- Step 4: Database loading ----------------------------------

    logging.info("Step 4 started: Load consolidated summary into database")

    # Load the final aggregated sales summary into the database
    load_summary(engine, summary)

    logging.info("Step 4 successfully completed")

    # ---- Step 5: Reconciliation audit -----------------------------

    logging.info("Step 5 started: Reconcile source and processed records")

    # Verify that every source record is either valid or quarantined
    # Also verify that the aggregated claim count matches valid records
    balanced = (
        total_rows == total_valid + total_rejected
        and int(summary["claim_count"].sum()) == total_valid
    )

    # Assign BALANCED or MISMATCH based on reconciliation results
    status = "BALANCED" if balanced else "MISMATCH"

    logging.info(
        "Status: %s | Total: %d | Valid: %d | Quarantined: %d",
        status, total_rows, total_valid, total_rejected
    )

    if not balanced:
        raise ValueError("Record reconciliation failed")

    logging.info("Step 5 successfully completed")

    # ---- Step 6: Performance report -------------------------------

    logging.info("Step 6 started: Calculate execution time and peak memory")

    # Calculate total execution time in seconds
    elapsed = time.perf_counter() - start_time

    # Get peak memory usage in bytes and convert it into megabytes
    peak_mb = tracemalloc.get_traced_memory()[1] / (1024 * 1024)

    # Stop memory tracking after collecting the peak value
    tracemalloc.stop()

    # Log performance metrics
    logging.info("Execution Time: %.2f seconds", elapsed)
    logging.info("Peak Memory Usage: %.2f MB", peak_mb)

    logging.info("Step 6 successfully completed")

    # Log script name and completion time
    logging.info(
        "%s completed at %s",
        Path(__file__).name,
        datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    )


# ====================================================================
# SCRIPT ENTRY POINT
# ====================================================================

# Execute main() only when this script is run directly
if __name__ == "__main__":
    main()
