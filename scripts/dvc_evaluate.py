"""
DVC evaluate stage — runs as part of `dvc repro`.

Scores the model produced by the train stage on the test split,
logs evaluation metrics to MLflow, writes metrics/eval_metrics.json
and a confusion matrix CSV for DVC plots.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import joblib
import mlflow
import numpy as np
import pandas as pd
import yaml
from sklearn.metrics import (
    accuracy_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
)
from sklearn.model_selection import train_test_split


def main() -> None:
    """Entry point for the DVC evaluate stage."""
    with open("params.yaml") as f:
        params = yaml.safe_load(f)["train"]

    data_path = Path("data/validated/dataset.csv")
    model_path = Path("models/model.joblib")
    scaler_path = Path("models/scaler.joblib")

    for p in [data_path, model_path, scaler_path]:
        if not p.exists():
            print(f"ERROR: {p} not found.", file=sys.stderr)
            sys.exit(1)

    df = pd.read_csv(data_path)
    feature_cols = [c for c in df.columns if c.startswith("feature_")]
    X, y = df[feature_cols].values, df["target"].values

    _, X_test, _, y_test = train_test_split(
        X, y,
        test_size=params["test_size"],
        random_state=params["random_state"],
        stratify=y,
    )

    scaler = joblib.load(scaler_path)
    model = joblib.load(model_path)
    X_test = scaler.transform(X_test)
    y_pred = model.predict(X_test)

    metrics: dict[str, float] = {
        "accuracy": round(accuracy_score(y_test, y_pred), 4),
        "f1": round(f1_score(y_test, y_pred, average="weighted"), 4),
        "precision": round(precision_score(y_test, y_pred, average="weighted"), 4),
        "recall": round(recall_score(y_test, y_pred, average="weighted"), 4),
    }

    # ── Log to MLflow ──────────────────────────────────────────────────────
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    mlflow.set_experiment("fluxforge-dvc-pipeline")
    with mlflow.start_run():
        mlflow.log_metrics(metrics)

    # ── Write DVC metrics + plots ──────────────────────────────────────────
    Path("metrics").mkdir(exist_ok=True)
    with open("metrics/eval_metrics.json", "w") as f:
        json.dump(metrics, f, indent=2)

    cm = confusion_matrix(y_test, y_pred)
    rows = []
    for i, row in enumerate(cm):
        for j, count in enumerate(row):
            rows.append({"actual": i, "predicted": j, "count": int(count)})
    pd.DataFrame(rows).to_csv("metrics/confusion_matrix.csv", index=False)

    print("Evaluation complete.")
    for k, v in metrics.items():
        print(f"  {k}: {v}")


if __name__ == "__main__":
    main()
