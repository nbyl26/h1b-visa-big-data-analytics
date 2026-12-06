"""Verify local ADC authentication and connectivity to BigQuery."""
from __future__ import annotations

import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from google.cloud import bigquery
from google.api_core.exceptions import GoogleAPIError


def main() -> int:
    project_root = Path(__file__).resolve().parents[1]
    load_dotenv(project_root / ".env")

    project_id = os.getenv("GCP_PROJECT_ID") or os.getenv("GOOGLE_CLOUD_PROJECT")
    if not project_id or project_id == "your-google-cloud-project-id":
        print("Set GCP_PROJECT_ID in the local .env file first.")
        return 2

    try:
        client = bigquery.Client(project=project_id)
        row = next(iter(client.query("SELECT 1 AS connectivity_check").result()))
        print(f"BigQuery connection OK: project={client.project}, result={row.connectivity_check}")
        return 0
    except GoogleAPIError as exc:
        print(f"BigQuery API error: {exc}")
        return 1
    except Exception as exc:  # includes ADC/configuration errors
        print(f"Connection check failed: {type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
