# Batch 16 Task 8: Chunked Claims Processor

Processes a 250,000-row claims file in chunks of 10,000 rows.

## Run
    pip install -r requirements.txt
    cp config/settings.example.ini config/settings.ini   # then edit credentials
    python src/generate_sample_claims.py
    python src/chunked_claims_processor.py

## Outputs
- `stg_claims_territory_summary` table
- `output/quarantined_claims.csv`
- `logs/chunked_processor.log`

## Notes
- If PostgreSQL is unavailable, the script uses SQLite (`data/pharma_ops.db`).
- A row failing several rules gets one reason: quantity, then rebate, then territory.
- Price bands for DRG-IMM-02 and DRG-NEU-04 are assumed (not given in the task).
