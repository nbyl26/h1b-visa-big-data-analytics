"""Check the local Python environment for the H-1B Big Data project."""
from __future__ import annotations

import importlib.metadata
import platform
import sys

PACKAGES = [
    "pandas",
    "numpy",
    "pyarrow",
    "kaggle",
    "google-cloud-bigquery",
    "google-cloud-storage",
    "db-dtypes",
    "pandas-gbq",
    "jupyterlab",
    "plotly",
]


def main() -> int:
    print(f"Python executable : {sys.executable}")
    print(f"Python version    : {sys.version.split()[0]}")
    print(f"Platform          : {platform.platform()}")
    missing: list[str] = []
    print("\nPackage versions:")
    for package in PACKAGES:
        try:
            version = importlib.metadata.version(package)
            print(f"  [OK] {package}=={version}")
        except importlib.metadata.PackageNotFoundError:
            print(f"  [MISSING] {package}")
            missing.append(package)
    if missing:
        print("\nSome packages are missing. Run: pip install -r requirements.txt")
        return 1
    print("\nEnvironment check passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
