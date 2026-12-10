"""Local FastAPI endpoints for starting and monitoring CSV loads."""

from __future__ import annotations

import csv
import logging
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal
from urllib.parse import quote
from uuid import uuid4

import psycopg
import uvicorn
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query
from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from pydantic import BaseModel
from psycopg import sql

from main import BATCH_SIZE, configured_csv_path, load_data, required_setting

logger = logging.getLogger(__name__)
app = FastAPI(title="Sales Data Loader")
MONGO_BATCH_SIZE = 1_000


class LoadJob(BaseModel):
    job_id: str
    status: Literal["queued", "running", "succeeded", "failed"]
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    row_counts: dict[str, int] | None = None
    error: str | None = None


jobs: dict[str, LoadJob] = {}
jobs_lock = threading.Lock()
active_job_id: str | None = None


def current_time() -> datetime:
    return datetime.now(timezone.utc)


def country_collection_name(country: str) -> str:
    collection_name = quote(
        country,
        safe="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-",
    )
    if collection_name.startswith("system."):
        collection_name = "%73" + collection_name[1:]
    return collection_name


def execute_load(job_id: str, batch_size: int) -> None:
    global active_job_id

    with jobs_lock:
        job = jobs[job_id]
        job.status = "running"
        job.started_at = current_time()

    try:
        row_counts = load_data(batch_size)
    except Exception as exc:
        logger.exception("Sales data load job %s failed", job_id)
        with jobs_lock:
            job.status = "failed"
            job.error = str(exc)
            job.finished_at = current_time()
    else:
        with jobs_lock:
            job.status = "succeeded"
            job.row_counts = row_counts
            job.finished_at = current_time()
    finally:
        with jobs_lock:
            active_job_id = None


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/mongo/sales/import")
def import_sales_to_mongodb(
    collections: list[str] | None = Query(default=None),
) -> dict[str, object]:
    load_dotenv(Path(__file__).with_name(".env"))
    try:
        mongo_uri = required_setting("MONGODB_URI")
        database_name = required_setting("MONGODB_DATABASE")
        csv_paths = [
            configured_csv_path("sales_records1", Path(__file__).parent),
            configured_csv_path("sales_records2", Path(__file__).parent),
        ]
    except ValueError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    requested_collections: set[str] | None = None
    if collections is not None:
        requested = [name.strip() for name in collections]
        if any(not name for name in requested):
            raise HTTPException(
                status_code=422,
                detail="Collection names cannot be empty.",
            )
        requested = list(dict.fromkeys(requested))
        if "ALL" in requested:
            if len(requested) != 1:
                raise HTTPException(
                    status_code=422,
                    detail='Use "ALL" by itself, not alongside collection names.',
                )
        else:
            requested_collections = set(requested)

    available_collections: set[str] = set()
    try:
        for path in csv_paths:
            with path.open("r", encoding="utf-8-sig", newline="") as csv_file:
                reader = csv.DictReader(csv_file)
                headers = reader.fieldnames
                if not headers or "Country" not in headers or "Region" not in headers:
                    raise HTTPException(
                        status_code=422,
                        detail=f"{path.name} must include Country and Region columns.",
                    )
                if len(headers) != len(set(headers)):
                    raise HTTPException(
                        status_code=422,
                        detail=f"{path.name} contains duplicate column names.",
                    )

                for line_number, row in enumerate(reader, start=2):
                    if None in row or any(value is None for value in row.values()):
                        raise HTTPException(
                            status_code=422,
                            detail=(
                                f"{path.name}, row {line_number} has an unexpected "
                                "number of fields."
                            ),
                        )
                    country = row["Country"].strip()
                    if not country:
                        raise HTTPException(
                            status_code=422,
                            detail=f"{path.name}, row {line_number} has an empty Country value.",
                        )
                    available_collections.add(country_collection_name(country))

        if requested_collections is not None:
            unknown_collections = sorted(
                requested_collections - available_collections
            )
            if unknown_collections:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Requested collections have no matching countries in the "
                        f"configured CSV files: {', '.join(unknown_collections)}"
                    ),
                )

        client: MongoClient | None = None
        try:
            client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5_000)
            client.admin.command("ping")
            database = client[database_name]
            row_counts: dict[str, int] = {}

            for path in csv_paths:
                with path.open("r", encoding="utf-8-sig", newline="") as csv_file:
                    reader = csv.DictReader(csv_file)
                    pending_records: dict[str, list[dict[str, str]]] = {}
                    for row in reader:
                        country = row["Country"].strip()
                        row["Country"] = country
                        collection_name = country_collection_name(country)
                        if (
                            requested_collections is not None
                            and collection_name not in requested_collections
                        ):
                            continue

                        pending = pending_records.setdefault(collection_name, [])
                        pending.append(row)
                        row_counts[collection_name] = (
                            row_counts.get(collection_name, 0) + 1
                        )

                        if len(pending) >= MONGO_BATCH_SIZE:
                            database[collection_name].insert_many(pending)
                            pending_records[collection_name] = []

                    for collection_name, records in pending_records.items():
                        if records:
                            database[collection_name].insert_many(records)
        except PyMongoError as exc:
            logger.exception("Failed to import sales records into MongoDB")
            raise HTTPException(
                status_code=503,
                detail="Unable to import sales records into MongoDB.",
            ) from exc
        except (OSError, csv.Error, UnicodeDecodeError) as exc:
            logger.exception("Failed to read configured sales CSV files")
            raise HTTPException(
                status_code=500,
                detail="Unable to read the configured sales CSV files.",
            ) from exc
        finally:
            if client is not None:
                client.close()
    except (OSError, csv.Error, UnicodeDecodeError) as exc:
        logger.exception("Failed to validate configured sales CSV files")
        raise HTTPException(
            status_code=500,
            detail="Unable to read the configured sales CSV files.",
        ) from exc

    return {
        "status": "loaded",
        "total_records": sum(row_counts.values()),
        "collections": row_counts,
    }


@app.delete("/mongo/collections")
def delete_mongo_collections(
    collections: list[str] = Query(..., min_length=1),
) -> dict[str, object]:
    load_dotenv(Path(__file__).with_name(".env"))
    try:
        mongo_uri = required_setting("MONGODB_URI")
        database_name = required_setting("MONGODB_DATABASE")
    except ValueError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    requested = [name.strip() for name in collections]
    if any(not name for name in requested):
        raise HTTPException(
            status_code=422,
            detail="Collection names cannot be empty.",
        )
    if "ALL" in requested and requested != ["ALL"]:
        raise HTTPException(
            status_code=422,
            detail='Use "ALL" by itself, not alongside collection names.',
        )

    requested = list(dict.fromkeys(requested))
    client: MongoClient | None = None
    try:
        client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5_000)
        client.admin.command("ping")
        database = client[database_name]

        if requested == ["ALL"]:
            requested = database.list_collection_names()
        else:
            existing = set(database.list_collection_names())
            missing = [name for name in requested if name not in existing]
            if missing:
                raise HTTPException(
                    status_code=404,
                    detail={
                        "message": "One or more collections do not exist.",
                        "collections": missing,
                    },
                )

        for collection_name in requested:
            database.drop_collection(collection_name)
    except PyMongoError as exc:
        logger.exception("Failed to delete MongoDB collections")
        raise HTTPException(
            status_code=503,
            detail="Unable to delete MongoDB collections.",
        ) from exc
    finally:
        if client is not None:
            client.close()

    return {
        "status": "deleted",
        "database": database_name,
        "collections": requested,
    }


@app.post("/loads", status_code=202, response_model=LoadJob)
def start_load(
    background_tasks: BackgroundTasks,
    batch_size: int = Query(default=BATCH_SIZE, ge=1),
) -> LoadJob:
    global active_job_id

    with jobs_lock:
        if active_job_id is not None:
            raise HTTPException(
                status_code=409,
                detail=f"Load job {active_job_id} is already running",
            )

        job = LoadJob(
            job_id=str(uuid4()),
            status="queued",
            created_at=current_time(),
        )
        jobs[job.job_id] = job
        active_job_id = job.job_id

    background_tasks.add_task(execute_load, job.job_id, batch_size)
    return job


@app.get("/loads/{job_id}", response_model=LoadJob)
def get_load_status(job_id: str) -> LoadJob:
    with jobs_lock:
        job = jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Load job not found")
        return job


@app.delete("/tables/{table_name}")
def delete_tables(table_name: str) -> dict[str, list[str]]:
    load_dotenv(Path(__file__).with_name(".env"))

    if table_name == "table_name_1":
        setting_names = ["table_name1"]
    elif table_name == "table_name_2":
        setting_names = ["table_name2"]
    elif table_name == "ALL":
        setting_names = ["table_name1", "table_name2"]
    else:
        raise HTTPException(
            status_code=400,
            detail="Invalid table selector. Use table_name_1, table_name_2, or ALL.",
        )

    try:
        dsn = required_setting("DATABASE_URL")
        tables = [
            required_setting(name, "tables_name2")
            if name == "table_name2"
            else required_setting(name)
            for name in setting_names
        ]
    except ValueError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    with jobs_lock:
        if active_job_id is not None:
            raise HTTPException(
                status_code=409,
                detail=f"Cannot drop tables while load job {active_job_id} is active",
            )
        try:
            with psycopg.connect(dsn) as connection:
                with connection.cursor() as cursor:
                    for table in tables:
                        cursor.execute(
                            sql.SQL("DROP TABLE {}").format(sql.Identifier(table))
                        )
        except psycopg.Error as exc:
            logger.exception("Failed to drop PostgreSQL tables")
            raise HTTPException(
                status_code=500,
                detail="Failed to drop the requested PostgreSQL table(s).",
            ) from exc

    return {"dropped": tables}


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000)
