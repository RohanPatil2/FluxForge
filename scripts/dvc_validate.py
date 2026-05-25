"""
DVC validate stage — runs as part of `dvc repro`.

Applies schema and quality checks to data/raw/dataset.csv and writes
the clean output to data/validated/dataset.csv.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd


def main() -> None:
    """Entry point for the DVC validate stage."""
    raw_path = Path("data/raw/dataset.csv")
    if not raw_path.exists():
        print(f"ERROR: {raw_path} not found. Run `dvc repro ingest` first.", file=sys.stderr)
        sys.exit(1)

    df = pd.read_csv(raw_path)
    errors: list[str] = []

    if df.isnull().any().any():
        errors.append("Dataset contains null values.")
    if df["target"].nunique() != 2:
        errors.append(f"Expected binary target, got {df['target'].nunique()} unique values.")
    if len(df) < 100:
        errors.append(f"Dataset too small: {len(df)} rows.")

    if errors:
        for e in errors:
            print(f"VALIDATION ERROR: {e}", file=sys.stderr)
        sys.exit(1)

    Path("data/validated").mkdir(parents=True, exist_ok=True)
    out = Path("data/validated/dataset.csv")
    df.to_csv(out, index=False)
    print(f"Validation passed. {len(df)} rows → {out}")


if __name__ == "__main__":
    main()
