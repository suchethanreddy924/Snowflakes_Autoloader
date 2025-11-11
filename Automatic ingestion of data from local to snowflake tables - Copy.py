#!/usr/bin/env python
# coding: utf-8

import os
import csv
import io
import time
import logging
import getpass
from typing import Dict, List, Optional

import snowflake.connector as sf
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler


def setup_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )


class MyHandler(FileSystemEventHandler):
    def __init__(
        self,
        account: str,
        user: str,
        password: str,
        database: str,
        warehouse: str,
        schema: str,
        directory_path: str,
        role: Optional[str] = None,
        copy_on_error: str = "ABORT_STATEMENT",
    ) -> None:
        self.account = account
        self.user = user
        self.password = password
        self.database = database
        self.warehouse = warehouse
        self.schema = schema
        self.directory_path = directory_path
        self.role = role
        self.copy_on_error = copy_on_error

        self.catalog_columns: Dict[str, List[str]] = {}
        self._initialize_catalog()

    def _connect(self):
        conn = sf.connect(
            account=self.account,
            user=self.user,
            password=self.password,
            database=self.database,
            warehouse=self.warehouse,
            schema=self.schema,
            role=self.role,
        )
        cur = conn.cursor()
        cur.execute(f"USE DATABASE {self.database}")
        cur.execute(f"USE SCHEMA {self.schema}")
        return conn, cur

    def _initialize_catalog(self) -> None:
        try:
            conn, cur = self._connect()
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

    def on_created(self, event):
        if event.is_directory:
            return
        if not event.src_path.lower().endswith(".csv"):
            return
        logging.info("New CSV file detected: %s", event.src_path)
        # Wait for file to be stable (finish writing)
        if not self._wait_for_stability(event.src_path):
            logging.warning("File did not stabilize in time: %s", event.src_path)
            return
        self.load_to_snowflake(event.src_path)

    @staticmethod
    def _wait_for_stability(path: str, min_stable_seconds: float = 2.0, timeout: float = 60.0) -> bool:
        start = time.time()
        last_size = -1
        stable_since = None
        while time.time() - start < timeout:
            try:
                size = os.path.getsize(path)
            except FileNotFoundError:
                time.sleep(0.5)
                continue
            if size == last_size:
                if stable_since is None:
                    stable_since = time.time()
                if time.time() - stable_since >= min_stable_seconds:
                    return True
            else:
                stable_since = None
                last_size = size
            time.sleep(0.5)
        return False

    @staticmethod
    def _detect_delimiter(file_path: str) -> str:
        with open(file_path, "r", newline="") as f:
            sample = f.read(2048)
            if not sample:
                return ","  # default
            try:
                dialect = csv.Sniffer().sniff(sample)
                return dialect.delimiter
            except Exception:
                return ","

    @staticmethod
    def _parse_header(file_path: str, delimiter: str) -> List[str]:
        with open(file_path, "r", newline="") as f:
            header = f.readline().strip()
        cols = [c.strip().strip('"') for c in header.split(delimiter)]
        return cols

    def load_to_snowflake(self, file_path: str) -> None:
        table_name = os.path.splitext(os.path.basename(file_path))[0]
        logging.info("Preparing to load file into Snowflake: %s", file_path)
        conn, cur = self._connect()
        try:
            delimiter = self._detect_delimiter(file_path)
            columns = self._parse_header(file_path, delimiter)
            target_table = self._match_table(table_name, columns)
            stage_name = f"{target_table}_stage"
            file_format_name = f"{target_table}_ff"

            self._ensure_table_and_format(cur, target_table, columns, delimiter, file_format_name, stage_name)

            local_uri = file_path.replace("\\", "/")
            cur.execute(f"PUT 'file://{local_uri}' @{stage_name} AUTO_COMPRESS = FALSE")
            logging.info("PUT completed: %s -> @%s", file_path, stage_name)

            cur.execute(
                f"""
                COPY INTO {target_table}
                FROM @{stage_name}
                FILE_FORMAT = (format_name = {file_format_name})
                ON_ERROR = {self.copy_on_error}
                """
            )
            logging.info("COPY INTO executed for table %s", target_table)
        except Exception as e:
            logging.error("Error loading file %s: %s", file_path, e)
        finally:
            cur.close()
            conn.close()

    def _match_table(self, table_name: str, new_columns: List[str]) -> str:
        # Prefer exact table name; fallback to prefix-based match on existing catalog
        lower_table = table_name.lower()
        if lower_table in self.catalog_columns:
            existing = [c.strip() for c in self.catalog_columns[lower_table]]
            if [c.strip() for c in new_columns] == existing:
                logging.info("Exact table match found: %s", table_name)
                return table_name
            else:
                logging.info("Table %s exists but header differs; creating new table", table_name)
                return table_name

        for existing_table in self.catalog_columns.keys():
            if lower_table.startswith(existing_table):
                existing_cols = [c.strip() for c in self.catalog_columns[existing_table]]
                if [c.strip() for c in new_columns] == existing_cols:
                    logging.info("Prefix-based match found: %s -> %s", table_name, existing_table)
                    return existing_table

        logging.info("No matching table found; will create: %s", table_name)
        return table_name

    def _ensure_table_and_format(
        self,
        cur,
        table_name: str,
        columns: List[str],
        delimiter: str,
        file_format_name: str,
        stage_name: str,
    ) -> None:
        # Create table if not exists with STRING columns (quoted to preserve names)
        cols_def = 
            ",".join([f'"{col}" STRING' for col in columns])
        cur.execute(f"CREATE TABLE IF NOT EXISTS {table_name} ({cols_def})")
        logging.info("Ensured table exists: %s", table_name)

        # Create or replace file format to keep delimiter consistent with incoming file
        cur.execute(
            f"""
            CREATE OR REPLACE FILE FORMAT {file_format_name}
            TYPE = 'CSV'
            FIELD_DELIMITER = '{delimiter}'
            SKIP_HEADER = 1
            """
        )
        logging.info("Ensured file format: %s", file_format_name)

        # Ensure stage exists
        cur.execute(f"CREATE STAGE IF NOT EXISTS {stage_name}")
        logging.info("Ensured stage: %s", stage_name)


def load_env_or_prompt() -> Dict[str, str]:
    account = os.getenv("SNOWFLAKE_ACCOUNT") or input("Snowflake Account: ")
    user = os.getenv("SNOWFLAKE_USER") or input("Snowflake User: ")
    password = os.getenv("SNOWFLAKE_PASSWORD") or getpass.getpass("Snowflake Password: ")
    database = os.getenv("SNOWFLAKE_DATABASE") or input("Snowflake Database: ")
    warehouse = os.getenv("SNOWFLAKE_WAREHOUSE") or input("Snowflake Warehouse: ")
    schema = os.getenv("SNOWFLAKE_SCHEMA") or input("Snowflake Schema: ")
    role = os.getenv("SNOWFLAKE_ROLE")
    directory_path = os.getenv("WATCH_DIR") or input("Directory path containing CSV files: ")
    copy_on_error = os.getenv("COPY_ON_ERROR", "ABORT_STATEMENT")
    return {
        "account": account,
        "user": user,
        "password": password,
        "database": database,
        "warehouse": warehouse,
        "schema": schema,
        "role": role,
        "directory_path": directory_path,
        "copy_on_error": copy_on_error,
    }


def main():
    setup_logging()
    cfg = load_env_or_prompt()
    observer = Observer()
    handler = MyHandler(
        cfg["account"],
        cfg["user"],
        cfg["password"],
        cfg["database"],
        cfg["warehouse"],
        cfg["schema"],
        cfg["directory_path"],
        role=cfg["role"],
        copy_on_error=cfg["copy_on_error"],
    )
    observer.schedule(handler, path=cfg["directory_path"], recursive=True)
    observer.start()
    logging.info("Observer started: %s", cfg["directory_path"])
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()


if __name__ == "__main__":
    main()

