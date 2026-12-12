# Sales CSV loader

This script creates one PostgreSQL table for each CSV file and loads its rows.
Column names come from the first row; all columns use PostgreSQL `TEXT` so CSV
values are not coerced or reformatted. Empty CSV fields remain empty strings.

## Setup

```powershell
python -m pip install -r requirements.txt
```

The script loads these settings from `.env` automatically:

- `sales_records1`, `sales_records2`: CSV file paths
- `table_name1`, `table_name2`: destination table names
- `DATABASE_URL`: PostgreSQL connection string

Copy `.env.example` to `.env` and set your CSV paths and database connection.
The scheduler also reads these optional settings from `.env`:

- `UPLOAD_TABLE1_TIME`, `UPLOAD_TABLE2_TIME`: local daily trigger times in
  `HH:MM` 24-hour format (default `08:40` and `08:45`)
- `UPLOAD_TABLE1_ENABLED`, `UPLOAD_TABLE2_ENABLED`: independent `ON`/`OFF`
  switches (default `ON`; `true`/`false`, `yes`/`no`, and `1`/`0` are also
  accepted)

Replace the example connection URL with one pointing to an existing PostgreSQL
database. Environment variables already set in your shell take precedence.

## Run

```powershell
python main.py
```

The loader reads each CSV incrementally and inserts batches of 5,000 rows, with
up to five batches running concurrently. Change the batch size with
`--batch-size`, for example `python main.py --batch-size 10000`.

To run the daily scheduler, keep this process running:

```powershell
python main.py --schedule
```

Each table has its own schedule worker and upload. A disabled table is logged
as skipped at its configured time and does not prevent the other table from
uploading. The scheduler uses the computer's local time and runs each table at
most once per day.

Batches are first loaded into temporary-in-purpose staging tables. Only after
all batches succeed does the script clear and refill the destination tables in
one transaction, preserving their definitions. If loading fails, the existing
destination data is left unchanged.

## Run through the local API

Start the API from this directory:

```powershell
python api.py
```

In another PowerShell window, start a load:

```powershell
$job = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/loads
$job
```

The response includes a `job_id`. Check its status and row counts with:

```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8000/loads/$($job.job_id)"
```

The API also provides `GET /health`. Only one load can run at a time; a second
request receives HTTP 409. The server binds to `127.0.0.1` and should not be
exposed publicly without adding authentication.

### Drop destination tables

The DELETE endpoint accepts only the selectors below; it uses the configured
table names from `.env`. Dropping tables permanently removes their data and
schema.

```powershell
curl.exe -X DELETE http://127.0.0.1:8000/tables/table_name_1
curl.exe -X DELETE http://127.0.0.1:8000/tables/table_name_2
curl.exe -X DELETE http://127.0.0.1:8000/tables/ALL
```

The API returns HTTP 400 for any other selector and HTTP 409 if a load is
currently active. `ALL` drops both destination tables in one transaction.

## Import sales records into MongoDB

Set `MONGODB_URI` and `MONGODB_DATABASE` in the `.env` file next to `api.py`.
Use `MONGODB_DATABASE=sales` to store the country collections in the `sales`
database. MongoDB creates the database when records are first inserted.
The existing `sales_records1` and `sales_records2` settings provide the two CSV
file paths. Both CSV files must include `Country` and `Region` headers. The API
creates one collection per country and stores each full CSV row, including its
region, in that country's collection. Repeated imports append records.

Install the requirements and start the API as shown above. Then trigger an
import from PowerShell:

```powershell
curl.exe -X POST http://127.0.0.1:8000/mongo/sales/import
```

To upload only selected country collections, pass their names as repeated
`collections` query parameters:

```powershell
curl.exe -X POST "http://127.0.0.1:8000/mongo/sales/import?collections=Sudan&collections=Syria&collections=Turkey"
```

Pass `collections=ALL` to upload records for every country found in both
configured CSV files. Omitting `collections` also imports all countries, which
preserves the original endpoint behavior:

```powershell
curl.exe -X POST "http://127.0.0.1:8000/mongo/sales/import?collections=ALL"
```

Requested names must match country collection names present in the CSV files.
The response reports the number of records stored in each selected collection.
Repeated imports append records.

Collection names preserve simple country names such as `India` and `China`;
special characters in other country names are URL-encoded to form safe
collection names.

### Delete MongoDB collections

The DELETE endpoint uses `MONGODB_DATABASE` from `.env`. Pass collection names
as repeated `collections` query parameters to delete only those collections:

```powershell
curl.exe -X DELETE "http://127.0.0.1:8000/mongo/collections?collections=India&collections=China"
```

Pass `ALL` by itself to delete every collection in the configured MongoDB
database:

```powershell
curl.exe -X DELETE "http://127.0.0.1:8000/mongo/collections?collections=ALL"
```

This permanently removes the selected collections and their data. If a
specifically requested collection does not exist, the endpoint returns HTTP 404
without deleting any of the requested collections.
