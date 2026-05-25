"""
Model Evaluation & Drift Detection DAG — FluxForge MLOps Pipeline.

Runs every 6 hours to:
1. Load the current production model from the FluxForge registry.
2. Score a recent sample of incoming data.
3. Compute feature-distribution drift (PSI) vs the training baseline.
4. Log evaluation metrics to MLflow.
5. Alert (via the FluxForge API status endpoint) if drift exceeds threshold.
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
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
FLUXFORGE_API_URL = os.getenv("FLUXFORGE_API_URL", "http://api:8000")
PSI_DRIFT_THRESHOLD = float(os.getenv("PSI_DRIFT_THRESHOLD", "0.2"))
MODEL_DIR = "/opt/airflow/models"
DATA_DIR = "/opt/airflow/data"


def _psi(expected: "np.ndarray", actual: "np.ndarray", buckets: int = 10) -> float:  # type: ignore[name-defined]  # noqa: F821
    """
    Compute the Population Stability Index between two distributions.

    PSI < 0.1  → no significant change
    PSI 0.1–0.2 → moderate change
    PSI > 0.2  → significant drift

    Args:
        expected: Reference distribution (training data).
        actual: Current distribution (live data sample).
        buckets: Number of equal-width histogram bins.

    Returns:
        float: PSI score.
    """
    import numpy as np

    breakpoints = np.linspace(
        min(expected.min(), actual.min()), max(expected.max(), actual.max()), buckets + 1
    )
    expected_dist = np.histogram(expected, bins=breakpoints)[0] / len(expected)
    actual_dist = np.histogram(actual, bins=breakpoints)[0] / len(actual)

    # Avoid log(0) by clipping to a small epsilon
    eps = 1e-6
    expected_dist = np.clip(expected_dist, eps, None)
    actual_dist = np.clip(actual_dist, eps, None)

    return float(np.sum((actual_dist - expected_dist) * np.log(actual_dist / expected_dist)))


@dag(
    dag_id="model_evaluation",
    default_args=DEFAULT_ARGS,
    description="Scheduled model evaluation and feature-drift detection",
    schedule="0 */6 * * *",  # every 6 hours
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["ml", "evaluation", "drift", "mlflow"],
)
def model_evaluation_dag():
    """Top-level DAG factory for the model evaluation pipeline."""

    @task()
    def load_production_model() -> dict[str, Any]:
        """
        Retrieve the current production model artefact from disk or MLflow.

        Returns:
            dict: Model path and metadata, or an indication that no model exists yet.
        """
        import joblib

        model_path = f"{MODEL_DIR}/model.joblib"
        if not os.path.exists(model_path):
            return {"model_available": False}

        model = joblib.load(model_path)
        return {
            "model_available": True,
            "model_path": model_path,
            "n_estimators": getattr(model, "n_estimators", None),
        }

    @task()
    def sample_recent_data() -> dict[str, Any]:
        """
        Pull a representative sample of recent inference traffic.

        In production this would query a feature store or inference log.
        Here we simulate it with random data drawn from a slightly shifted
        distribution to exercise drift detection.

        Returns:
            dict: Path to the sampled dataset.
        """
        import numpy as np
        import pandas as pd

        os.makedirs(f"{DATA_DIR}/samples", exist_ok=True)
        n = 2_000
        # Slight distributional shift on feature_1 to trigger PSI in demo
        np.random.seed(99)
        df = pd.DataFrame(
            {
                "feature_1": np.random.normal(0.5, 1.2, n),  # shifted mean/std
                "feature_2": np.random.uniform(-1, 1, n),
                "feature_3": np.random.exponential(1, n),
                "feature_4": np.random.randint(0, 5, n).astype(float),
            }
        )
        sample_path = f"{DATA_DIR}/samples/recent_sample.csv"
        df.to_csv(sample_path, index=False)
        return {"sample_path": sample_path, "n_samples": n}

    @task()
    def compute_drift(model_meta: dict[str, Any], sample_meta: dict[str, Any]) -> dict[str, Any]:
        """
        Compute PSI drift between training baseline and current sample.

        Args:
            model_meta: Output of ``load_production_model``.
            sample_meta: Output of ``sample_recent_data``.

        Returns:
            dict: Per-feature PSI scores and an overall drift flag.
        """
        import numpy as np
        import pandas as pd

        if not model_meta.get("model_available"):
            return {"drift_computed": False, "reason": "no_model"}

        validated_path = f"{DATA_DIR}/validated/dataset.csv"
        sample_path = sample_meta["sample_path"]

        if not os.path.exists(validated_path):
            return {"drift_computed": False, "reason": "no_baseline"}

        baseline = pd.read_csv(validated_path)
        current = pd.read_csv(sample_path)

        feature_cols = [c for c in baseline.columns if c.startswith("feature_")]
        psi_scores: dict[str, float] = {}
        for col in feature_cols:
            if col in current.columns:
                psi_scores[col] = round(
                    _psi(baseline[col].values, current[col].values), 4
                )

        max_psi = max(psi_scores.values(), default=0.0)
        drift_detected = max_psi > PSI_DRIFT_THRESHOLD

        return {
            "drift_computed": True,
            "psi_scores": psi_scores,
            "max_psi": max_psi,
            "drift_detected": drift_detected,
        }

    @task()
    def score_sample(model_meta: dict[str, Any], sample_meta: dict[str, Any]) -> dict[str, Any]:
        """
        Run the production model over the recent sample and collect basic stats.

        Args:
            model_meta: Output of ``load_production_model``.
            sample_meta: Output of ``sample_recent_data``.

        Returns:
            dict: Prediction distribution summary.
        """
        import joblib
        import numpy as np
        import pandas as pd

        if not model_meta.get("model_available"):
            return {"scored": False}

        scaler_path = f"{MODEL_DIR}/scaler.joblib"
        model = joblib.load(model_meta["model_path"])

        df = pd.read_csv(sample_meta["sample_path"])
        X = df[[c for c in df.columns if c.startswith("feature_")]].values

        if os.path.exists(scaler_path):
            scaler = joblib.load(scaler_path)
            X = scaler.transform(X)

        preds = model.predict(X)
        proba = model.predict_proba(X)[:, 1]

        return {
            "scored": True,
            "n_samples": len(preds),
            "positive_rate": round(float(np.mean(preds)), 4),
            "mean_confidence": round(float(np.mean(proba)), 4),
        }

    @task()
    def log_evaluation_to_mlflow(
        drift_result: dict[str, Any],
        score_result: dict[str, Any],
    ) -> str:
        """
        Log drift metrics and scoring summary to a dedicated MLflow evaluation run.

        Args:
            drift_result: Output of ``compute_drift``.
            score_result: Output of ``score_sample``.

        Returns:
            str: MLflow run ID.
        """
        import mlflow

        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        mlflow.set_experiment("fluxforge-evaluation")

        metrics: dict[str, float] = {}
        if drift_result.get("drift_computed"):
            metrics.update({f"psi_{k}": v for k, v in drift_result["psi_scores"].items()})
            metrics["max_psi"] = drift_result["max_psi"]
            metrics["drift_detected"] = float(drift_result["drift_detected"])
        if score_result.get("scored"):
            metrics["positive_rate"] = score_result["positive_rate"]
            metrics["mean_confidence"] = score_result["mean_confidence"]

        run_id = "none"
        try:
            with mlflow.start_run() as run:
                if metrics:
                    mlflow.log_metrics(metrics)
                run_id = run.info.run_id
        except Exception as exc:
            print(f"MLflow logging failed (non-fatal): {exc}")

        return run_id

    @task()
    def alert_if_drift(drift_result: dict[str, Any]) -> None:
        """
        Emit an alert through the FluxForge API when significant drift is detected.

        Args:
            drift_result: Output of ``compute_drift``.
        """
        import httpx

        if not drift_result.get("drift_detected"):
            print("No significant drift detected. All clear.")
            return

        max_psi = drift_result.get("max_psi", 0)
        print(
            f"DRIFT ALERT: max PSI={max_psi} exceeds threshold={PSI_DRIFT_THRESHOLD}. "
            "Consider retraining the model."
        )

        try:
            httpx.post(
                f"{FLUXFORGE_API_URL}/api/v1/pipelines/trigger",
                json={"dag_id": "ml_training_pipeline", "triggered_by": "drift_detector",
                      "conf": {"reason": "drift_detected", "max_psi": max_psi}},
                timeout=10,
            )
        except Exception as exc:
            print(f"Auto-retrain trigger failed: {exc}")

    # ── Wire up ────────────────────────────────────────────────────────────
    prod_model = load_production_model()
    sample = sample_recent_data()
    drift = compute_drift(prod_model, sample)
    scores = score_sample(prod_model, sample)
    mlflow_run = log_evaluation_to_mlflow(drift, scores)
    alert_if_drift(drift)

    prod_model >> [drift, scores]
    [drift, scores] >> mlflow_run


model_evaluation_dag()
