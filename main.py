"""Load two CSV files into PostgreSQL with concurrent insert batches."""""""""
#Author :Rishokha
from __future__ import annotations

import argparse
import csv
import os
import sys
import threading
import uuid
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from pathlib import Path

import psycopg
from psycopg import sql
from dotenv import load_dotenv

MAX_IDENTIFIER_BYTES = 63
BATCH_SIZE = 5_000
PARALLEL_BATCHES = 5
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
        "--batch-size",
        type=int,
        default=BATCH_SIZE,
        help=f"number of rows per insert batch (default: {BATCH_SIZE})",
    )
    return parser.parse_args()


def load_data(batch_size: int = BATCH_SIZE) -> dict[str, int]:
    env_path = Path(__file__).with_name(".env")
    load_dotenv(env_path)
    if batch_size < 1:
        raise ValueError("--batch-size must be at least 1")

    csv_files = [
        configured_csv_path("sales_records1", env_path.parent),
        configured_csv_path("sales_records2", env_path.parent),
    ]
    tables = [
        required_setting("table_name1"),
        required_setting("table_name2", "tables_name2"),
    ]
    dsn = required_setting("DATABASE_URL")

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


def main() -> int:
    args = parse_args()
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