# Data Architecture

Initial target layers:
1. Raw: immutable original source file and/or raw BigQuery table.
2. Clean: validated and standardized BigQuery table.
3. Analytics: analysis-ready tables or views consumed by Looker Studio.

Finalize storage locations, schemas, partitioning, and clustering only after profiling the actual dataset and checking the available Google Cloud quota/billing mode.
