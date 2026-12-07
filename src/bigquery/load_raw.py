
import os
from pathlib import Path

from dotenv import load_dotenv
from google.cloud import bigquery

# Load konfigurasi project
PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
DATASET_ID = os.getenv("BQ_DATASET_RAW", "h1b_raw")
LOCATION = os.getenv("BQ_LOCATION", "US")

CSV_PATH = PROJECT_ROOT / "data/raw/h1b_visa/h1b_kaggle.csv"
TABLE_NAME = "h1b_petitions_raw"
EXPECTED_ROWS = 3_002_458

if not PROJECT_ID:
    raise ValueError("GCP_PROJECT_ID belum diatur di file .env")

if not CSV_PATH.exists():
    raise FileNotFoundError(f"Dataset tidak ditemukan: {CSV_PATH}")

# Inisialisasi BigQuery
client = bigquery.Client(project=PROJECT_ID)

# Buat dataset jika belum tersedia
dataset_id = f"{PROJECT_ID}.{DATASET_ID}"
dataset = bigquery.Dataset(dataset_id)
dataset.location = LOCATION

client.create_dataset(dataset, exists_ok=True)

table_id = f"{dataset_id}.{TABLE_NAME}"

# Schema ditentukan secara eksplisit
schema = [
    bigquery.SchemaField("source_row_id", "INT64"),
    bigquery.SchemaField("case_status", "STRING"),
    bigquery.SchemaField("employer_name", "STRING"),
    bigquery.SchemaField("soc_name", "STRING"),
    bigquery.SchemaField("job_title", "STRING"),
    bigquery.SchemaField("full_time_position", "STRING"),
    bigquery.SchemaField("prevailing_wage", "FLOAT64"),
    bigquery.SchemaField("year", "FLOAT64"),
    bigquery.SchemaField("worksite", "STRING"),
    bigquery.SchemaField("lon", "STRING"),
    bigquery.SchemaField("lat", "STRING"),
]

job_config = bigquery.LoadJobConfig(
    source_format=bigquery.SourceFormat.CSV,
    skip_leading_rows=1,
    schema=schema,
    field_delimiter=",",
    quote_character='"',
    allow_quoted_newlines=True,
    null_markers=["NA", ""],
    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
)

print(f"Starting upload: {CSV_PATH.name}")
print(f"Destination: {table_id}")
print(f"File size: {CSV_PATH.stat().st_size:,} bytes")

# Upload CSV langsung dari komputer ke BigQuery
with CSV_PATH.open("rb") as file:
    job = client.load_table_from_file(
        file,
        table_id,
        job_config=job_config,
        location=LOCATION,
    )

print(f"Upload job submitted: {job.job_id}")

# Tunggu proses selesai dan tampilkan error jika terjadi
job.result()

# Validasi hasil upload
table = client.get_table(table_id)

print("\nUPLOAD COMPLETED")
print(f"Table       : {table.full_table_id}")
print(f"Rows loaded : {table.num_rows:,}")
print(f"Columns     : {len(table.schema)}")

if table.num_rows != EXPECTED_ROWS:
    raise RuntimeError(
        f"Row count mismatch! Expected {EXPECTED_ROWS:,}, "
        f"received {table.num_rows:,}"
    )

print("\nSUCCESS: BigQuery raw table verified.")
