
from pathlib import Path
import pandas as pd

# Dataset sumber
FILE_PATH = Path("data/raw/h1b_visa/h1b_kaggle.csv")
CHUNK_SIZE = 100_000

if not FILE_PATH.exists():
    raise FileNotFoundError(f"Dataset tidak ditemukan: {FILE_PATH}")

total_rows = 0
missing_counts = {}
category_counts = {}
first_chunk = None
data_types = {}

# Baca dataset bertahap agar penggunaan RAM lebih terkendali
for chunk in pd.read_csv(
    FILE_PATH,
    chunksize=CHUNK_SIZE,
    low_memory=False
):
    chunk.columns = chunk.columns.astype(str).str.strip()

    if first_chunk is None:
        first_chunk = chunk.head(3)
        data_types = chunk.dtypes.astype(str).to_dict()

    total_rows += len(chunk)

    for column, count in chunk.isna().sum().items():
        missing_counts[column] = (
            missing_counts.get(column, 0) + int(count)
        )

    # Ringkasan kategori penting untuk analisis
    for column in ["CASE_STATUS", "YEAR"]:
        if column in chunk.columns:
            values = (
                chunk[column]
                .fillna("<NULL>")
                .astype(str)
                .value_counts()
            )

            category_counts.setdefault(column, {})

            for value, count in values.items():
                category_counts[column][value] = (
                    category_counts[column].get(value, 0)
                    + int(count)
                )

# Buat laporan
report = [
    "H-1B VISA DATASET PROFILE",
    "=" * 50,
    f"File         : {FILE_PATH}",
    f"File size    : {FILE_PATH.stat().st_size:,} bytes",
    f"Total rows   : {total_rows:,}",
    f"Total columns: {len(data_types)}",
    "",
    "COLUMN DATA TYPES",
    "-" * 50,
]

for column, dtype in data_types.items():
    report.append(f"{column}: {dtype}")

report.extend([
    "",
    "MISSING VALUES",
    "-" * 50,
])

for column, count in missing_counts.items():
    percentage = (count / total_rows * 100) if total_rows else 0
    report.append(
        f"{column}: {count:,} ({percentage:.2f}%)"
    )

for column, values in category_counts.items():
    report.extend([
        "",
        f"{column} DISTRIBUTION",
        "-" * 50,
    ])

    for value, count in sorted(
        values.items(),
        key=lambda item: item[1],
        reverse=True
    ):
        report.append(f"{value}: {count:,}")

report.extend([
    "",
    "SAMPLE DATA (3 ROWS)",
    "-" * 50,
    first_chunk.to_string(index=False),
])

# Simpan laporan
output_path = Path("reports/dataset_profile.txt")
output_path.parent.mkdir(parents=True, exist_ok=True)
output_path.write_text("\n".join(report), encoding="utf-8")

print("\n".join(report))
print(f"\nReport saved to: {output_path}")
