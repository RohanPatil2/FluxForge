"""
DVC ingest stage — runs as part of `dvc repro`.

Generates (or downloads) the raw dataset and saves it to data/raw/dataset.csv.
Replace the synthetic generation with a real data source in production.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd


def main() -> None:
    """Entry point for the DVC ingest stage."""
    np.random.seed(42)
    n = 10_000

    df = pd.DataFrame(
        {
            "feature_1": np.random.normal(0, 1, n),
            "feature_2": np.random.uniform(-1, 1, n),
            "feature_3": np.random.exponential(1, n),
            "feature_4": np.random.randint(0, 5, n).astype(float),
            "target": np.random.randint(0, 2, n),
        }
    )

    Path("data/raw").mkdir(parents=True, exist_ok=True)
    out = Path("data/raw/dataset.csv")
    df.to_csv(out, index=False)
    print(f"Ingested {len(df)} rows → {out}")


if __name__ == "__main__":
    main()
