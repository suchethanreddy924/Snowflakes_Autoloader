#!/usr/bin/env python
# coding: utf-8

import os
import time
import csv
import logging
import tempfile
from typing import Dict, List, Optional, Iterator, Any, Tuple

import pyodbc
import snowflake.connector as sf


def setup_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )


def get_env(name: str, default: Optional[str] = None, required: bool = False) -> str:
    v = os.getenv(name, default)
    if required and not v:
        raise RuntimeError(f"Missing required env var: {name}")
    return v


class AzureSqlToSnowflakeLoader:
    """Loads data from Azure SQL tables into Snowflake incrementally using a watermark column.

    Watermark column is fixed to 'last_modified_at'. On first run (no checkpoint), performs a full load.
    Subsequent runs fetch rows where last_modified_at > saved watermark.
    """

    def __init__(self) -> None:
        # Azure SQL config
        self.az_server = get_env("AZURESQL_SERVER", required=True)
        self.az_db = get_env("AZURESQL_DB", required=True)
        self.az_user = get_env("AZURESQL_USER", required=True)
        self.az_password = get_env("AZURESQL_PASSWORD", required=True)
        self.az_driver = get_env("AZURESQL_DRIVER", "ODBC Driver 18 for SQL Server")
        self.tables = self._parse_tables(get_env("AZURESQL_TABLES", required=True))
        self.poll_interval = int(get_env("POLL_INTERVAL_SECONDS", "60"))
        self.chunk_size = int(get_env("AZURESQL_CHUNK_SIZE", "10000"))
        self.watermark_col = "last_modified_at"

        # Snowflake config
        self.sf_account = get_env("SNOWFLAKE_ACCOUNT", required=True)
        self.sf_user = get_env("SNOWFLAKE_USER", required=True)
        self.sf_password = get_env("SNOWFLAKE_PASSWORD", required=True)
        self.sf_database = get_env("SNOWFLAKE_DATABASE", required=True)
        self.sf_warehouse = get_env("SNOWFLAKE_WAREHOUSE", required=True)
        self.sf_schema = get_env("SNOWFLAKE_SCHEMA", required=True)
        self.sf_role = get_env("SNOWFLAKE_ROLE", None)
        self.copy_on_error = get_env("COPY_ON_ERROR", "ABORT_STATEMENT")
        self.target_match_mode = get_env("TARGET_MATCH_MODE", "exact").lower()  # 'exact' or 'prefix'

        self.catalog_columns: Dict[str, List[str]] = {}
        self._initialize_catalog()

    @staticmethod
    def _parse_tables(cfg: str) -> List[str]:
        # Format: "orders,customers,products"
        return [t.strip() for t in cfg.split(",") if t.strip()]

    def _azure_conn(self):
        conn_str = (
            f"DRIVER={{{{self.az_driver}}}};"
            f"SERVER={self.az_server};"
            f"DATABASE={self.az_db};"
            f"UID={self.az_user};"
            f"PWD={self.az_password};"
            "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
        )
        return pyodbc.connect(conn_str)

    def _snowflake_conn(self):
        conn = sf.connect(
            account=self.sf_account,
            user=self.sf_user,
            password=self.sf_password,
            database=self.sf_database,
            warehouse=self.sf_warehouse,
            schema=self.sf_schema,
            role=self.sf_role,
        )
        cur = conn.cursor()
        cur.execute(f"USE DATABASE {self.sf_database}")
        cur.execute(f"USE SCHEMA {self.sf_schema}")
        return conn, cur

    def _initialize_catalog(self) -> None:
        try:
            conn, cur = self._snowflake_conn()
            logging.info("Loading existing table schema from Snowflake...")
            cur.execute(
                """
                SELECT table_name, column_name, ordinal_position
                FROM information_schema.columns
                ORDER BY table_name, ordinal_position
                """
            )
            for table_name, column_name, _ in cur:
                self.catalog_columns.setdefault(table_name.lower(), []).append(column_name)
            logging.info("Loaded schema for %d tables", len(self.catalog_columns))
        except Exception as e:
            logging.warning("Failed to initialize catalog: %s", e)
        finally:
            try:
                cur.close()
                conn.close()
            except Exception:
                pass

    def _ensure_control_table(self, cur) -> None:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS _INGEST_WATERMARKS (
                source_table STRING PRIMARY KEY,
                watermark TIMESTAMP_NTZ
            )
            """
        )

    def _get_watermark(self, cur, source_table: str) -> Optional[str]:
        cur.execute("SELECT watermark FROM _INGEST_WATERMARKS WHERE source_table=%s", (source_table,))
        row = cur.fetchone()
        return row[0] if row else None

    def _set_watermark(self, cur, source_table: str, watermark: str) -> None:
        cur.execute(
            """
            MERGE INTO _INGEST_WATERMARKS t USING (SELECT %s AS source_table, %s AS watermark) s
            ON t.source_table = s.source_table
            WHEN MATCHED THEN UPDATE SET t.watermark = s.watermark
            WHEN NOT MATCHED THEN INSERT (source_table, watermark) VALUES (s.source_table, s.watermark)
            """,
            (source_table, watermark),
        )

    def _fetch_rows(self, az_cur, table: str, last_wm: Optional[str]) -> Iterator[List[Any]]:
        wm_col = self.watermark_col
        if last_wm:
            query = f"SELECT * FROM [{table}] WHERE [{wm_col}] > ? ORDER BY [{wm_col}] ASC"
            az_cur.execute(query, (last_wm,))
        else:
            query = f"SELECT * FROM [{table}] ORDER BY [{wm_col}] ASC"
            az_cur.execute(query)

        while True:
            rows = az_cur.fetchmany(self.chunk_size)
            if not rows:
                break
            yield rows

    @staticmethod
    def _header_from_description(az_cur) -> List[str]:
        return [col[0] for col in az_cur.description]

    @staticmethod
    def _write_csv(temp_path: str, header: List[str], rows: List[Any]) -> None:
        with open(temp_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            for r in rows:
                writer.writerow(list(r))

    def _ensure_table_and_format(self, cur, table_name: str, columns: List[str], delimiter: str = ",") -> Tuple[str, str]:
        cols_def = 
            ",".join([f'"{c}" STRING' for c in columns])
        cur.execute(f"CREATE TABLE IF NOT EXISTS {table_name} ({cols_def})")
        file_format = f"{table_name}_ff"
        stage = f"{table_name}_stage"
        cur.execute(
            f"""
            CREATE OR REPLACE FILE FORMAT {file_format}
            TYPE='CSV' FIELD_DELIMITER='{delimiter}' SKIP_HEADER=1
            """
        )
        cur.execute(f"CREATE STAGE IF NOT EXISTS {stage}")
        return stage, file_format

    def _put_and_copy(self, cur, local_path: str, stage: str, file_format: str, table_name: str) -> None:
        uri = local_path.replace("\\", "/")
        cur.execute(f"PUT 'file://{uri}' @{stage} AUTO_COMPRESS=FALSE")
        cur.execute(
            f"""
            COPY INTO {table_name}
            FROM @{stage}
            FILE_FORMAT=(format_name={file_format})
            ON_ERROR={self.copy_on_error}
            """
        )

    def _match_table(self, source_table: str, new_columns: List[str]) -> str:
        lower_name = source_table.lower()
        mode = self.target_match_mode
        if mode == "exact" and lower_name in self.catalog_columns:
            existing = [c.strip() for c in self.catalog_columns[lower_name]]
            if [c.strip() for c in new_columns] == existing:
                logging.info("Exact match: %s", source_table)
                return source_table
            else:
                logging.info("Exact name exists but schema differs; creating new table: %s", source_table)
                return source_table

        if mode == "prefix":
            for existing_table in self.catalog_columns.keys():
                if lower_name.startswith(existing_table):
                    existing_cols = [c.strip() for c in self.catalog_columns[existing_table]]
                    if [c.strip() for c in new_columns] == existing_cols:
                        logging.info("Prefix match: %s -> %s", source_table, existing_table)
                        return existing_table

        logging.info("No matching table found; will create: %s", source_table)
        return source_table

    def process_table(self, table: str) -> None:
        logging.info("Processing table: %s", table)
        az_conn = self._azure_conn()
        sf_conn, sf_cur = self._snowflake_conn()
        try:
            self._ensure_control_table(sf_cur)
            last_wm = self._get_watermark(sf_cur, table)
            az_cur = az_conn.cursor()

            rows_iter = self._fetch_rows(az_cur, table, last_wm)
            latest_wm = last_wm

            header_initialized = False
            target_table = None
            stage = None
            file_format = None

            for rows in rows_iter:
                if not rows:
                    continue
                header = self._header_from_description(az_cur)
                if not header_initialized:
                    target_table = self._match_table(table, header)
                    stage, file_format = self._ensure_table_and_format(sf_cur, target_table, header, ",")
                    header_initialized = True

                # Write chunk to temp CSV
                with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
                    tmp_path = tmp.name
                self._write_csv(tmp_path, header, rows)

                # Copy chunk into Snowflake
                self._put_and_copy(sf_cur, tmp_path, stage, file_format, target_table)

                # Compute latest watermark from this chunk
                try:
                    wm_idx = header.index(self.watermark_col)
                except ValueError:
                    raise RuntimeError(
                        f"Watermark column '{self.watermark_col}' not found in table {table}"
                    )
                chunk_latest = rows[-1][wm_idx]
                latest_wm = str(chunk_latest)

                # Clean up temp file
                try:
                    os.remove(tmp_path)
                except Exception:
                    logging.warning("Failed to remove temp file: %s", tmp_path)

            # Persist watermark if advanced
            if latest_wm and latest_wm != last_wm:
                self._set_watermark(sf_cur, table, latest_wm)
                logging.info("Updated watermark for %s to %s", table, latest_wm)
            else:
                logging.info("No new rows for %s", table)

        except Exception as e:
            logging.error("Error processing table %s: %s", table, e)
        finally:
            try:
                sf_cur.close(); sf_conn.close()
            except Exception:
                pass
            try:
                az_conn.close()
            except Exception:
                pass

    def run(self) -> None:
        logging.info("Starting Azure SQL -> Snowflake loader")
        while True:
            for table in self.tables:
                self.process_table(table)
            time.sleep(self.poll_interval)


def main():
    setup_logging()
    loader = AzureSqlToSnowflakeLoader()
    loader.run()


if __name__ == "__main__":
    main()