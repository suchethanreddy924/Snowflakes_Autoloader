# Snowflake Autoloaders

This repo provides two ingestion utilities:
- Local CSV Autoloader: watches a local directory and loads CSVs into Snowflake safely and automatically.
- Azure SQL Loader: performs an initial full load from Azure SQL tables, then incremental loads using a `last_modified_at` watermark checkpoint.

Quick Start
- Copy `.env.example` to `.env` and fill in values.
- Install dependencies: `pip install -r requirements.txt`.
- Run CSV loader: `python "Automatic ingestion of data from local to snowflake tables - Copy.py"`.
- Run Azure loader: `python azure_to_snowflake_loader.py`.

## Local CSV Autoloader

Watches a local directory for new CSV files and automatically ingests them into Snowflake. It creates/ensures a stage, file format, and table based on the CSV header, then uploads (`PUT`) and loads (`COPY INTO`).

## Features
- Directory watcher using `watchdog` on Windows/Linux/Mac.
- Environment-based configuration (no hard-coded credentials).
- Safer ingestion: table is created with `IF NOT EXISTS`, stage and file format ensured.
- Schema-aware appends: compares headers to existing table columns.
- Robust delimiter detection and file stability check before loading.
- Configurable `COPY` error handling via `COPY_ON_ERROR`.

## Requirements
- Python 3.9+
- Snowflake role with permissions to create stages, file formats, and tables.

Install dependencies:

```bash
pip install -r requirements.txt
```

## Configuration
Create a `.env` file (or set environment variables) based on `.env.example`:

```
SNOWFLAKE_ACCOUNT=xy12345.us-east-1
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=YOUR_DB
SNOWFLAKE_WAREHOUSE=YOUR_WH
SNOWFLAKE_SCHEMA=PUBLIC
SNOWFLAKE_ROLE=ACCOUNTADMIN
WATCH_DIR=C:\\data\\incoming_csvs
COPY_ON_ERROR=ABORT_STATEMENT  # or CONTINUE
LOG_LEVEL=INFO
```

> Note: `WATCH_DIR` must be a local path accessible to the machine running the script.

## Run Locally

```bash
python "Automatic ingestion of data from local to snowflake tables - Copy.py"
```

The script will read env vars. If any are missing, it prompts interactively.

## Azure SQL Loader
`azure_to_snowflake_loader.py` performs initial full loads and then incremental loads from Azure SQL into Snowflake using a fixed watermark column `last_modified_at`.

### Requirements
- Python 3.9+
- Azure SQL connectivity and `ODBC Driver 18 for SQL Server` installed.
- Snowflake permissions to create stages, file formats, tables.

### Configure
Add the following variables to your `.env` (see `.env.example`):

```
AZURESQL_SERVER=myserver.database.windows.net
AZURESQL_DB=my_database
AZURESQL_USER=my_username
AZURESQL_PASSWORD=my_password
AZURESQL_DRIVER=ODBC Driver 18 for SQL Server
AZURESQL_TABLES=orders,customers
POLL_INTERVAL_SECONDS=60
AZURESQL_CHUNK_SIZE=10000
TARGET_MATCH_MODE=exact  # exact or prefix

# Snowflake settings (shared with the CSV autoloader)
SNOWFLAKE_ACCOUNT=xy12345.us-east-1
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=YOUR_DB
SNOWFLAKE_WAREHOUSE=YOUR_WH
SNOWFLAKE_SCHEMA=PUBLIC
SNOWFLAKE_ROLE=ACCOUNTADMIN
COPY_ON_ERROR=ABORT_STATEMENT
LOG_LEVEL=INFO
```

### Behavior
- Checkpointing: saves the latest `last_modified_at` per source table in `_INGEST_WATERMARKS` in Snowflake.
- First run (no checkpoint): full load.
- Subsequent runs: incremental rows where `last_modified_at > checkpoint`.
- Target table matching: `TARGET_MATCH_MODE=exact` uses the same name; `prefix` will append to existing tables whose names are a prefix of the source and whose schemas match.

### Run
```bash
python azure_to_snowflake_loader.py
```

## CSV Expectations
- First row is a header. Column names become Snowflake columns (type `STRING`).
- If a file's base name matches (or starts with) an existing table and the headers are equal, the data is appended.
- Otherwise, the script creates a new table named after the file base name.

## GitHub Integration
No CI workflow is included. If desired, you can create your own GitHub Actions workflow to install dependencies and run basic connectivity checks using repository secrets.

## Troubleshooting
- Permission errors: ensure your `SNOWFLAKE_ROLE` has privileges on the target database/schema.
- Header mismatches: the script appends only when headers match exactly; normalize your headers if needed.
- Delimiter detection: falls back to comma if detection fails.
- PUT path: Windows paths are converted to `file://` with forward slashes for Snowflake.

## License
Proprietary / internal use unless otherwise specified by the repo owner.