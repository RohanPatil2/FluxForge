"""
DVC train stage — runs as part of `dvc repro`.

Trains a RandomForest classifier from the validated dataset, logs
parameters and metrics to MLflow, and writes the model artefact to
models/model.joblib so DVC can cache and version it.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import joblib
import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import yaml
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler


def load_params() -> dict:
    """Load hyperparameters from DVC params.yaml.

    Returns:
        dict: Training hyperparameters.
    """
    with open("params.yaml") as f:
        return yaml.safe_load(f)["train"]


def main() -> None:
    """Entry point for the DVC train stage."""
    params = load_params()

    # ── Load data ──────────────────────────────────────────────────────────
    data_path = Path("data/validated/dataset.csv")
    if not data_path.exists():
        print(f"ERROR: {data_path} not found. Run `dvc repro validate` first.", file=sys.stderr)
        sys.exit(1)

    df = pd.read_csv(data_path)
    feature_cols = [c for c in df.columns if c.startswith("feature_")]
    X, y = df[feature_cols].values, df["target"].values

    X_train, X_test, y_train, y_test = train_test_split(
        X, y,
        test_size=params["test_size"],
        random_state=params["random_state"],
        stratify=y,
    )

    # ── Feature engineering ────────────────────────────────────────────────
    scaler = StandardScaler()
    X_train = scaler.fit_transform(X_train)
    X_test = scaler.transform(X_test)

    # ── Train ──────────────────────────────────────────────────────────────
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    mlflow.set_experiment("fluxforge-dvc-pipeline")

    clf = RandomForestClassifier(
        n_estimators=params["n_estimators"],
        max_depth=params["max_depth"],
        min_samples_split=params["min_samples_split"],
        random_state=params["random_state"],
        n_jobs=-1,
    )

    with mlflow.start_run():
        mlflow.log_params(params)
        clf.fit(X_train, y_train)
        train_acc = float(clf.score(X_train, y_train))
        mlflow.log_metric("train_accuracy", train_acc)
        mlflow.sklearn.log_model(clf, "model")

    # ── Persist artefacts ──────────────────────────────────────────────────
    Path("models").mkdir(exist_ok=True)
    joblib.dump(clf, "models/model.joblib")
    joblib.dump(scaler, "models/scaler.joblib")

    Path("metrics").mkdir(exist_ok=True)
    train_metrics = {"train_accuracy": round(train_acc, 4)}
    with open("metrics/train_metrics.json", "w") as f:
        json.dump(train_metrics, f, indent=2)

    print(f"Training complete. train_accuracy={train_acc:.4f}")


if __name__ == "__main__":
    main()
