
##############################################################################################################################
#  Script Name   : generate_sample_claims.py                        
#  Objective     : Generate 250,000 mock prescription claims with intentional data quality issues for testing the 
#                  memory-safe chunked claims processing pipeline.  
#  Created By    : Priyanka U                                       
#  Created Date  : 24.12.2026                                       
#  Modified By   :                                                  
#  Modified Date : 
#  Comments      :  Input:No external input file is required.The script generates mock prescription claims using predefined
#                   drug codes, price ranges, territories and claim dates.
#
#                   Execution:Run from the project root directory:py src/generate_sample_claims.py   
#
#                   Output: data/incoming/wholesaler_claims_250k.csv  
#                              
###############################################################################################################################

# Pseudocode:
#   1. Import required libraries and define constants.
#   2. Define drug price ranges and valid territories.
#   3. Create helper functions to generate territories and rebates
#      with intentional invalid values.
#   4. Initialize logging, random seed and output directory.
#   5. Create the CSV file and write column headers.
#   6. Generate 250,000 claims with sequential IDs and write
#      each record into the CSV file.
#   7. Log the total records generated and execution completion.

# ====================================================================
# IMPORTS
# ====================================================================

import csv
import logging
import random
from datetime import date, datetime, timedelta
from pathlib import Path

# ====================================================================
# SECTION 1: CONSTANTS
# ====================================================================

# Total number of mock prescription claims to generate
TOTAL_ROWS = 250_000

# Output CSV file location relative to the project root
OUTPUT = Path(__file__).resolve().parents[1] / "data/incoming/wholesaler_claims_250k.csv"

# Minimum and maximum unit price (USD) for each drug code
PRICE_BANDS = {
    "DRG-ONC-01": (450, 1200),
    "DRG-IMM-02": (200, 600),
    "DRG-CRD-03": (45, 120),
    "DRG-NEU-04": (80, 300),
    "DRG-ONC-05": (450, 1200),
}

# Valid sales territories
TERRITORIES = ["NORTH", "SOUTH", "EAST", "WEST"]

# ====================================================================
# SECTION 2: HELPER FUNCTIONS
# ====================================================================

def messy_territory() -> str:
    """Generate territories with random casing, spaces and invalid values."""

    # Introduce approximately 1% invalid territory values
    if random.random() < 0.01:
        return "UNKNOWN_ZONE"

    # Randomly select a valid territory
    name = random.choice(TERRITORIES)

    # Randomly change the letter casing
    name = random.choice([name, name.lower(), name.title()])

    # Introduce unnecessary leading/trailing spaces
    return random.choice([name, f" {name} ", f"{name} "])


def random_rebate() -> str:
    """Generate rebate values with missing and out-of-range entries."""

    # Generate a random value between 0 and 1 to decide the rebate type
    roll = random.random()

    # Introduce approximately 5% missing rebate values
    if roll < 0.05:
        return ""

    # Introduce approximately 1% rebate values above 25%
    if roll < 0.06:
        return f"{random.uniform(25.1, 60):.2f}"

    # Generate normal rebate values between 0% and 20%
    return f"{random.uniform(0, 20):.2f}"


# ====================================================================
# SECTION 3: MAIN DATA GENERATION FUNCTION
# ====================================================================

def main() -> None:
    """Generate mock prescription claims and write them into a CSV file."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    # Log script name and execution start time
    logging.info(
    "%s started at %s",
    Path(__file__).name,
    datetime.now().strftime("%d/%m/%Y %H:%M:%S")
)

    # Step 1: Initialize random seed and prepare output directory
    logging.info("Step 1 started: Initialize random seed and create output directory")

    random.seed(42)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)

    logging.info("Step 1 successfully completed")

    # Step 2: Create CSV file and write headers
    logging.info("Step 2 started: Create CSV file and write column headers")

    with OUTPUT.open("w", newline="", encoding="utf-8") as handle:

        writer = csv.writer(handle)

        writer.writerow([
            "claim_id", "drug_code", "territory", "vials_qty",
            "unit_price_usd", "rebate_pct", "claim_date"
        ])

        logging.info("Step 2 successfully completed")

        # Step 3: Generate prescription claim records
        logging.info("Step 3 started: Generate 250,000 prescription claims")

        for number in range(1, TOTAL_ROWS + 1):

            drug = random.choice(list(PRICE_BANDS))

            qty = (
                random.choice([0, -2])
                if random.random() < 0.01
                else random.randint(1, 20)
            )

            writer.writerow([
                f"CLM-{number:06d}",
                drug,
                messy_territory(),
                qty,
                f"{random.uniform(*PRICE_BANDS[drug]):.2f}",
                random_rebate(),
                date(2026, 1, 1) + timedelta(days=random.randrange(365))
            ])

    logging.info("Step 3 successfully completed")

    # Step 4: Verify generated output
    logging.info("Step 4 started: Verify generated claims and output file")

    logging.info("Total claims generated: %s", TOTAL_ROWS)
    logging.info("Output file: %s", OUTPUT)

    logging.info("Step 4 successfully completed")

    # Log script name and execution completion time
    logging.info(
    "%s completed at %s",
    Path(__file__).name,
    datetime.now().strftime("%d/%m/%Y %H:%M:%S")
)

# ====================================================================
# SCRIPT ENTRY POINT
# ====================================================================

# Execute main() only when this file is run directly
if __name__ == "__main__":
    main()
