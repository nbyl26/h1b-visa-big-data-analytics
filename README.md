# H-1B Visa Petitions — Big Data Analytics

Project individu Analisis Big Data menggunakan dataset **H-1B Visa Petitions 2011–2016**.

> Status: project setup. Jumlah baris, ukuran file, struktur final, dan hasil analisis akan dicatat setelah dataset diunduh dan diverifikasi. Jangan menganggap angka dari salinan dataset lain sebagai hasil verifikasi file kerja.

## Stack
- Python 3.12 (64-bit) untuk akuisisi, profiling, validasi, dan preprocessing.
- BigQuery untuk penyimpanan dan analisis SQL.
- Looker Studio untuk dashboard.
- Git/GitHub untuk version control dan dokumentasi.

## Dataset
- Kaggle: <https://www.kaggle.com/datasets/nsharan/h-1b-visa>
- Dataset slug: `nsharan/h-1b-visa`
- Periode yang diteliti: 2011–2016
- Simpan unduhan asli di `data/raw/` dan jangan mengubahnya.

## Struktur project
- `data/raw/`: salinan data asli (tidak di-commit).
- `data/processed/`: hasil transformasi (tidak di-commit kecuali file kecil yang memang perlu dibagikan).
- `notebooks/`: eksplorasi dan analisis interaktif.
- `src/`: kode Python yang dapat digunakan ulang.
- `sql/`: skema, transformasi, dan query BigQuery.
- `docs/`: data dictionary, arsitektur, dan log pengerjaan.
- `reports/`: laporan dan gambar pendukung.
- `dashboard/`: dokumentasi tautan dan rancangan dashboard.

## Setup lokal (Windows PowerShell)

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Jika PowerShell menolak aktivasi environment, jalankan untuk sesi terminal saat ini:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

## Credentials and data safety
- Jangan commit `kaggle.json`, `.env`, service-account JSON, token, atau kredensial apa pun.
- Jangan menaruh dataset mentah berukuran besar di GitHub.
- Gunakan `.env.example` hanya sebagai template; salin menjadi `.env` dan isi nilai lokal.
- Untuk Google Cloud lokal, utamakan Application Default Credentials melalui `gcloud auth application-default login`; jangan membuat service-account key kecuali benar-benar diperlukan.

## Reproducibility
Catat perintah, tanggal, versi tools, hasil pemeriksaan, dan commit pada `docs/execution_log.md`. Setelah environment stabil, simpan versi dependensi aktual dengan `pip freeze > requirements-lock.txt`.

## Project stages
1. Business case and problem definition
2. Data identification
3. Data acquisition and filtering
4. Data extraction and storage
5. Data validation and cleansing
6. Data aggregation and representation
7. Data analysis
8. Data visualization
9. Utilization of analysis results
