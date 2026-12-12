"""Load two CSV files into PostgreSQL with concurrent insert batches."""""""""
#Author :Rishokha
from __future__ import annotations

import argparse
import csv
import os
import sys
import threading
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import datetime, time as datetime_time
from pathlib import Path

import psycopg
from psycopg import sql
from dotenv import load_dotenv

MAX_IDENTIFIER_BYTES = 63
BATCH_SIZE = 5_000
PARALLEL_BATCHES = 5
SCHEDULE_POLL_SECONDS = 1
_worker_state = threading.local()


def validate_identifier(name: str, description: str) -> None:
    if not name:
        raise ValueError(f"{description} cannot be empty")
    if len(name.encode("utf-8")) > MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"{description} {name!r} exceeds PostgreSQL's "
            f"{MAX_IDENTIFIER_BYTES}-byte identifier limit"
        )


def read_headers(reader: csv.reader, path: Path) -> list[str]:
    try:
        headers = next(reader)
    except StopIteration as exc:
        raise ValueError(f"{path} is empty and has no header row") from exc

    if not headers or any(not header.strip() for header in headers):
        raise ValueError(f"{path} contains an empty column name")
    if len(set(headers)) != len(headers):
        raise ValueError(f"{path} contains duplicate column names")

    for header in headers:
        validate_identifier(header, "Column name")
    return headers


def required_setting(*names: str) -> str:
    for name in names:
        value = os.environ.get(name)
        if value and value.strip():
            return value.strip()
    raise ValueError(f"Missing required .env setting: {names[0]}")


def configured_csv_path(setting: str, env_directory: Path) -> Path:
    path = Path(required_setting(setting)).expanduser()
    if not path.is_absolute():
        path = env_directory / path
    return path


def insert_batch(
    cursor: psycopg.Cursor[tuple[object, ...]],
    table: str,
    headers: list[str],
    rows: list[list[str]],
) -> None:
    statement = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier(table),
        sql.SQL(", ").join(sql.Identifier(header) for header in headers),
        sql.SQL(", ").join(sql.Placeholder() for _ in headers),
    )
    cursor.executemany(statement, rows)


def initialize_worker(
    dsn: str,
    connections: list[psycopg.Connection],
    connections_lock: threading.Lock,
) -> None:
    connection = psycopg.connect(dsn)
    _worker_state.connection = connection
    with connections_lock:
        connections.append(connection)


def insert_batch_worker(
    table: str,
    headers: list[str],
    rows: list[list[str]],
) -> None:
    connection = getattr(_worker_state, "connection", None)
    if connection is None:
        raise RuntimeError("Batch worker has no PostgreSQL connection")

    with connection.transaction():
        with connection.cursor() as cursor:
            insert_batch(cursor, table, headers, rows)


def create_staging_table(
    cursor: psycopg.Cursor[tuple[object, ...]],
    path: Path,
    staging_table: str,
) -> list[str]:
    with path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        headers = read_headers(csv.reader(csv_file), path)

    column_definitions = sql.SQL(", ").join(
        sql.SQL("{} TEXT").format(sql.Identifier(header)) for header in headers
    )
    cursor.execute(
        sql.SQL("CREATE TABLE {} ({})").format(
            sql.Identifier(staging_table), column_definitions
        )
    )
    return headers


def load_csv_batches(
    executor: ThreadPoolExecutor,
    pending: set[Future[None]],
    path: Path,
    staging_table: str,
    headers: list[str],
    batch_size: int,
) -> int:
    row_count = 0
    with path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.reader(csv_file)
        if read_headers(reader, path) != headers:
            raise ValueError(f"{path} changed while it was being loaded")

        insert_batch_rows: list[list[str]] = []
        for line_number, row in enumerate(reader, start=2):
            if len(row) != len(headers):
                raise ValueError(
                    f"{path}, row {line_number}: expected {len(headers)} fields, "
                    f"found {len(row)}"
                )
            insert_batch_rows.append(row)
            if len(insert_batch_rows) >= batch_size:
                pending.add(
                    executor.submit(
                        insert_batch_worker,
                        staging_table,
                        headers,
                        insert_batch_rows,
                    )
                )
                row_count += len(insert_batch_rows)
                insert_batch_rows = []
                if len(pending) >= PARALLEL_BATCHES:
                    completed, _ = wait(pending, return_when=FIRST_COMPLETED)
                    pending.difference_update(completed)
                    for future in completed:
                        future.result()

        if insert_batch_rows:
            pending.add(
                executor.submit(
                    insert_batch_worker,
                    staging_table,
                    headers,
                    insert_batch_rows,
                )
            )
            row_count += len(insert_batch_rows)

    return row_count


def publish_staging_tables(
    dsn: str,
    paths: list[Path],
    tables: list[str],
    staging_tables: list[str],
    headers_by_file: list[list[str]],
) -> None:
    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            for path, table, staging_table, headers in zip(
                paths, tables, staging_tables, headers_by_file, strict=True
            ):
                validate_identifier(table, "Table name")
                column_definitions = sql.SQL(", ").join(
                    sql.SQL("{} TEXT").format(sql.Identifier(header))
                    for header in headers
                )
                cursor.execute(
                    sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                        sql.Identifier(table), column_definitions
                    )
                )
                cursor.execute(
                    sql.SQL("DELETE FROM {}").format(sql.Identifier(table))
                )
                columns = sql.SQL(", ").join(
                    sql.Identifier(header) for header in headers
                )
                cursor.execute(
                    sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {}").format(
                        sql.Identifier(table),
                        columns,
                        columns,
                        sql.Identifier(staging_table),
                    )
                )
                cursor.execute(
                    sql.SQL("DROP TABLE {}").format(sql.Identifier(staging_table))
                )


def drop_staging_tables(dsn: str, staging_tables: list[str]) -> None:
    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            for staging_table in staging_tables:
                cursor.execute(
                    sql.SQL("DROP TABLE IF EXISTS {}").format(
                        sql.Identifier(staging_table)
                    )
                )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load the configured CSV files into PostgreSQL."
    )
    parser.add_argument(
        "--schedule",
        action="store_true",
        help="run the independent daily table upload schedules from .env",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=BATCH_SIZE,
        help=f"number of rows per insert batch (default: {BATCH_SIZE})",
    )
    return parser.parse_args()


def configured_schedule_time(setting: str, default: str) -> datetime_time:
    value = os.environ.get(setting, default).strip()
    try:
        return datetime.strptime(value, "%H:%M").time()
    except ValueError as exc:
        raise ValueError(f"{setting} must be a time in HH:MM format") from exc


def configured_switch(setting: str) -> bool:
    value = os.environ.get(setting, "ON").strip().lower()
    if value in {"on", "true", "1", "yes"}:
        return True
    if value in {"off", "false", "0", "no"}:
        return False
    raise ValueError(f"{setting} must be ON or OFF")


def configured_tables() -> tuple[list[Path], list[str], str]:
    env_path = Path(__file__).with_name(".env")
    csv_files = [
        configured_csv_path("sales_records1", env_path.parent),
        configured_csv_path("sales_records2", env_path.parent),
    ]
    tables = [
        required_setting("table_name1"),
        required_setting("table_name2", "tables_name2"),
    ]
    dsn = required_setting("DATABASE_URL")
    return csv_files, tables, dsn


def load_data(
    batch_size: int = BATCH_SIZE,
    table_indices: tuple[int, ...] = (0, 1),
) -> dict[str, int]:
    env_path = Path(__file__).with_name(".env")
    load_dotenv(env_path)
    if batch_size < 1:
        raise ValueError("--batch-size must be at least 1")
    if not table_indices or any(index not in (0, 1) for index in table_indices):
        raise ValueError("table_indices must contain 0, 1, or both")
    if len(set(table_indices)) != len(table_indices):
        raise ValueError("table_indices cannot contain duplicates")

    all_csv_files, all_tables, dsn = configured_tables()
    csv_files = [all_csv_files[index] for index in table_indices]
    tables = [all_tables[index] for index in table_indices]

    for path in csv_files:
        if not path.is_file():
            raise FileNotFoundError(f"CSV file not found: {path}")

    staging_tables = [f"load_{uuid.uuid4().hex}" for _ in csv_files]
    worker_connections: list[psycopg.Connection] = []
    connections_lock = threading.Lock()
    try:
        with psycopg.connect(dsn) as connection:
            with connection.cursor() as cursor:
                headers_by_file = [
                    create_staging_table(cursor, path, staging_table)
                    for path, staging_table in zip(
                        csv_files, staging_tables, strict=True
                    )
                ]

        row_counts = []
        with ThreadPoolExecutor(
            max_workers=PARALLEL_BATCHES,
            initializer=initialize_worker,
            initargs=(dsn, worker_connections, connections_lock),
        ) as executor:
            pending: set[Future[None]] = set()
            for path, staging_table, headers in zip(
                csv_files, staging_tables, headers_by_file, strict=True
            ):
                row_counts.append(
                    load_csv_batches(
                        executor,
                        pending,
                        path,
                        staging_table,
                        headers,
                        batch_size,
                    )
                )
            while pending:
                completed, pending = wait(
                    pending, return_when=FIRST_COMPLETED
                )
                for future in completed:
                    future.result()

        publish_staging_tables(
            dsn, csv_files, tables, staging_tables, headers_by_file
        )
    except (OSError, csv.Error, ValueError, RuntimeError, psycopg.Error) as exc:
        try:
            drop_staging_tables(dsn, staging_tables)
        except psycopg.Error as cleanup_error:
            raise RuntimeError(
                f"{exc}; staging cleanup also failed: {cleanup_error}"
            ) from exc
        raise
    finally:
        for connection in worker_connections:
            connection.close()

    return dict(zip(tables, row_counts, strict=True))


def run_scheduled_upload(
    table_number: int,
    enabled: bool,
    batch_size: int,
) -> None:
    if not enabled:
        print(f"Skipped Table {table_number} upload: its schedule is OFF.", flush=True)
        return

    print(f"Starting scheduled upload for Table {table_number}.", flush=True)
    try:
        row_counts = load_data(batch_size, table_indices=(table_number - 1,))
    except (OSError, csv.Error, ValueError, RuntimeError, psycopg.Error) as exc:
        print(
            f"Table {table_number} upload failed: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return

    for table, count in row_counts.items():
        print(
            f"Uploaded {count} rows to Table {table_number} ({table!r}).",
            flush=True,
        )


def run_table_schedule(
    table_number: int,
    schedule_time: datetime_time,
    enabled: bool,
    batch_size: int,
) -> None:
    last_run_date = None
    while True:
        now = datetime.now()
        if now.date() != last_run_date and now.time() >= schedule_time:
            last_run_date = now.date()
            run_scheduled_upload(table_number, enabled, batch_size)
        time.sleep(SCHEDULE_POLL_SECONDS)


def run_scheduler(batch_size: int) -> None:
    env_path = Path(__file__).with_name(".env")
    load_dotenv(env_path)
    if batch_size < 1:
        raise ValueError("--batch-size must be at least 1")

    schedules = (
        (
            1,
            configured_schedule_time("UPLOAD_TABLE1_TIME", "08:40"),
            configured_switch("UPLOAD_TABLE1_ENABLED"),
        ),
        (
            2,
            configured_schedule_time("UPLOAD_TABLE2_TIME", "08:45"),
            configured_switch("UPLOAD_TABLE2_ENABLED"),
        ),
    )
    threads = []
    for table_number, schedule_time, enabled in schedules:
        state = "enabled" if enabled else "disabled"
        print(
            f"Table {table_number} is {state}; scheduled daily at "
            f"{schedule_time.strftime('%H:%M')} local time.",
            flush=True,
        )
        thread = threading.Thread(
            target=run_table_schedule,
            args=(table_number, schedule_time, enabled, batch_size),
            name=f"table-{table_number}-schedule",
            daemon=True,
        )
        thread.start()
        threads.append(thread)

    try:
        while any(thread.is_alive() for thread in threads):
            time.sleep(60)
    except KeyboardInterrupt:
        print("Scheduler stopped.", flush=True)


def main() -> int:
    args = parse_args()
    if args.schedule:
        try:
            run_scheduler(args.batch_size)
        except (OSError, ValueError) as exc:
            print(f"Error starting scheduler: {exc}", file=sys.stderr)
            return 1
        return 0

    try:
        row_counts = load_data(args.batch_size)
    except (OSError, csv.Error, ValueError, RuntimeError, psycopg.Error) as exc:
        print(f"Error loading CSV data: {exc}", file=sys.stderr)
        return 1

    for table, count in row_counts.items():
        print(f"Loaded {count} rows into table {table!r}.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())