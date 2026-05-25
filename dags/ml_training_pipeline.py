"""
ML Training Pipeline DAG — FluxForge MLOps Pipeline.

End-to-end supervised-learning pipeline:
1. Load & split the validated dataset.
2. Feature engineering.
3. Model training with hyperparameter sweep.
4. Evaluation — logs metrics to MLflow.
5. Model registration in the FluxForge model registry.
6. Conditional promotion to production if evaluation thresholds are met.
"""

from __future__ import annotations

import os
from datetime import timedelta
from typing import Any

from airflow.decorators import dag, task
from airflow.utils.dates import days_ago

DEFAULT_ARGS: dict = {
    "owner": "fluxforge",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

DATA_DIR = "/opt/airflow/data"
VALIDATED_PATH = f"{DATA_DIR}/validated/dataset.csv"
MODEL_DIR = "/opt/airflow/models"

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
FLUXFORGE_API_URL = os.getenv("FLUXFORGE_API_URL", "http://api:8000")

# Minimum accuracy to auto-promote a model to production
PROMOTION_ACCURACY_THRESHOLD = float(os.getenv("PROMOTION_THRESHOLD", "0.80"))


@dag(
    dag_id="ml_training_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end ML training: load → feature engineering → train → evaluate → register",
    schedule=None,  # triggered externally via the FluxForge API
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["ml", "training", "mlflow"],
)
def ml_training_pipeline():
    """Top-level DAG factory for the ML training pipeline."""

    @task()
    def load_and_split() -> dict[str, Any]:
        """
        Load the validated dataset and split it into train/test sets.

        Returns:
            dict: Paths to the serialised train/test arrays.
        """
        import pandas as pd
        import numpy as np
        import joblib
        from sklearn.model_selection import train_test_split

        os.makedirs(MODEL_DIR, exist_ok=True)

        if not os.path.exists(VALIDATED_PATH):
            # Fallback: generate synthetic data when DAG is run standalone
            np.random.seed(0)
            n = 5_000
            df = pd.DataFrame(
                {
                    "feature_1": np.random.normal(0, 1, n),
                    "feature_2": np.random.uniform(-1, 1, n),
                    "feature_3": np.random.exponential(1, n),
                    "feature_4": np.random.randint(0, 5, n).astype(float),
                    "target": np.random.randint(0, 2, n),
                }
            )
        else:
            df = pd.read_csv(VALIDATED_PATH)

        feature_cols = [c for c in df.columns if c.startswith("feature_")]
        X, y = df[feature_cols].values, df["target"].values
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42, stratify=y
        )

        split_path = f"{MODEL_DIR}/split.joblib"
        joblib.dump({"X_train": X_train, "X_test": X_test, "y_train": y_train, "y_test": y_test}, split_path)
        return {"split_path": split_path, "n_train": len(X_train), "n_test": len(X_test)}

    @task()
    def feature_engineering(split_meta: dict[str, Any]) -> dict[str, Any]:
        """
        Apply feature engineering to the raw split data.

        Steps:
            - StandardScaler normalisation of numeric features.

        Args:
            split_meta: Output of ``load_and_split``.

        Returns:
            dict: Paths to the transformed arrays and fitted scaler.
        """
        import joblib
        from sklearn.preprocessing import StandardScaler

        data = joblib.load(split_meta["split_path"])
        scaler = StandardScaler()
        X_train_scaled = scaler.fit_transform(data["X_train"])
        X_test_scaled = scaler.transform(data["X_test"])

        fe_path = f"{MODEL_DIR}/fe_data.joblib"
        scaler_path = f"{MODEL_DIR}/scaler.joblib"
        joblib.dump(
            {
                "X_train": X_train_scaled,
                "X_test": X_test_scaled,
                "y_train": data["y_train"],
                "y_test": data["y_test"],
            },
            fe_path,
        )
        joblib.dump(scaler, scaler_path)
        return {**split_meta, "fe_path": fe_path, "scaler_path": scaler_path}

    @task()
    def train_model(fe_meta: dict[str, Any]) -> dict[str, Any]:
        """
        Train a Random Forest classifier; log parameters and artefacts to MLflow.

        Args:
            fe_meta: Output of ``feature_engineering``.

        Returns:
            dict: MLflow run ID, model artifact path, and hyperparameters used.
        """
        import joblib
        import mlflow
        import mlflow.sklearn
        from sklearn.ensemble import RandomForestClassifier

        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        mlflow.set_experiment("fluxforge-training")

        data = joblib.load(fe_meta["fe_path"])

        hyperparams: dict[str, Any] = {
            "n_estimators": 100,
            "max_depth": 10,
            "min_samples_split": 5,
            "random_state": 42,
            "n_jobs": -1,
        }

        with mlflow.start_run() as run:
            mlflow.log_params(hyperparams)
            model = RandomForestClassifier(**hyperparams)
            model.fit(data["X_train"], data["y_train"])

            model_path = f"{MODEL_DIR}/model.joblib"
            joblib.dump(model, model_path)
            mlflow.sklearn.log_model(model, artifact_path="model")
            mlflow.log_artifact(fe_meta["scaler_path"], artifact_path="preprocessor")

        return {
            **fe_meta,
            "mlflow_run_id": run.info.run_id,
            "model_path": model_path,
            "hyperparams": hyperparams,
        }

    @task()
    def evaluate_model(train_meta: dict[str, Any]) -> dict[str, Any]:
        """
        Evaluate the trained model and log metrics to MLflow.

        Args:
            train_meta: Output of ``train_model``.

        Returns:
            dict: Evaluation metrics (accuracy, f1, precision, recall).

        Raises:
            ValueError: If model accuracy falls below a minimum viability threshold.
        """
        import joblib
        import mlflow
        from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score

        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

        data = joblib.load(train_meta["fe_path"])
        model = joblib.load(train_meta["model_path"])

        y_pred = model.predict(data["X_test"])
        metrics: dict[str, float] = {
            "accuracy": round(accuracy_score(data["y_test"], y_pred), 4),
            "f1": round(f1_score(data["y_test"], y_pred, average="weighted"), 4),
            "precision": round(precision_score(data["y_test"], y_pred, average="weighted"), 4),
            "recall": round(recall_score(data["y_test"], y_pred, average="weighted"), 4),
        }

        with mlflow.start_run(run_id=train_meta["mlflow_run_id"]):
            mlflow.log_metrics(metrics)

        if metrics["accuracy"] < 0.50:
            raise ValueError(
                f"Model accuracy {metrics['accuracy']} is below minimum viability threshold of 0.50"
            )

        return {**train_meta, "metrics": metrics}

    @task()
    def register_model(eval_meta: dict[str, Any]) -> dict[str, Any]:
        """
        Register the evaluated model in the FluxForge model registry and MLflow.

        Args:
            eval_meta: Output of ``evaluate_model``.

        Returns:
            dict: Registered model ID and promotion eligibility flag.
        """
        import httpx
        import mlflow
        from mlflow.tracking import MlflowClient

        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        client = MlflowClient()

        # Register in MLflow model registry
        model_uri = f"runs:/{eval_meta['mlflow_run_id']}/model"
        mlflow_model_name = "fluxforge-classifier"
        try:
            reg = mlflow.register_model(model_uri, mlflow_model_name)
            print(f"MLflow model version: {reg.version}")
        except Exception as exc:
            print(f"MLflow registration skipped: {exc}")

        # Register in FluxForge API
        payload = {
            "name": "fluxforge-classifier",
            "version": eval_meta["mlflow_run_id"][:8],
            "framework": "sklearn",
            "description": "Random Forest binary classifier — auto-registered by training DAG",
            "artifact_path": eval_meta["model_path"],
            "metrics": eval_meta["metrics"],
            "parameters": eval_meta["hyperparams"],
            "tags": {"dag": "ml_training_pipeline", "mlflow_run_id": eval_meta["mlflow_run_id"]},
        }

        fluxforge_model_id: str | None = None
        try:
            resp = httpx.post(f"{FLUXFORGE_API_URL}/api/v1/models", json=payload, timeout=10)
            resp.raise_for_status()
            fluxforge_model_id = resp.json().get("id")
        except Exception as exc:
            print(f"FluxForge registration warning: {exc}")

        eligible = eval_meta["metrics"]["accuracy"] >= PROMOTION_ACCURACY_THRESHOLD
        return {**eval_meta, "fluxforge_model_id": fluxforge_model_id, "promote_eligible": eligible}

    @task.branch()
    def should_promote(registration_meta: dict[str, Any]) -> str:
        """
        Branch task: decide whether to promote the model to production.

        Args:
            registration_meta: Output of ``register_model``.

        Returns:
            str: Task ID of the next task to execute.
        """
        if registration_meta.get("promote_eligible") and registration_meta.get("fluxforge_model_id"):
            return "promote_to_production"
        return "skip_promotion"

    @task()
    def promote_to_production(registration_meta: dict[str, Any]) -> None:
        """
        Promote the model to production via the FluxForge API.

        Args:
            registration_meta: Output of ``register_model``.
        """
        import httpx

        model_id = registration_meta["fluxforge_model_id"]
        try:
            resp = httpx.post(
                f"{FLUXFORGE_API_URL}/api/v1/models/{model_id}/promote", timeout=10
            )
            resp.raise_for_status()
            print(f"Model {model_id} promoted to production.")
        except Exception as exc:
            print(f"Promotion failed: {exc}")

    @task()
    def skip_promotion(registration_meta: dict[str, Any]) -> None:
        """Log that the model did not meet promotion criteria.

        Args:
            registration_meta: Output of ``register_model``.
        """
        accuracy = registration_meta.get("metrics", {}).get("accuracy", 0)
        print(
            f"Model not promoted. Accuracy={accuracy} < threshold={PROMOTION_ACCURACY_THRESHOLD}"
        )

    # ── Wire up ────────────────────────────────────────────────────────────
    split = load_and_split()
    fe = feature_engineering(split)
    trained = train_model(fe)
    evaluated = evaluate_model(trained)
    registered = register_model(evaluated)
    branch = should_promote(registered)
    branch >> [promote_to_production(registered), skip_promotion(registered)]


ml_training_pipeline()
