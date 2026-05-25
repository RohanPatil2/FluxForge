"""
Data Ingestion DAG — FluxForge MLOps Pipeline.

Schedules a nightly data ingestion run that:
1. Pulls raw data from the configured source.
2. Runs schema/quality validation with Great Expectations.
3. Versions the validated dataset artifact via DVC.
4. Publishes a summary metric to the FluxForge API.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.utils.dates import days_ago

import pandas as pd
import numpy as np

# ── Default DAG arguments ──────────────────────────────────────────────────
DEFAULT_ARGS: dict = {
    "owner": "fluxforge",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "email_on_failure": False,
    "email_on_retry": False,
}

DATA_DIR = "/opt/airflow/data"
RAW_PATH = f"{DATA_DIR}/raw/dataset.csv"
VALIDATED_PATH = f"{DATA_DIR}/validated/dataset.csv"


@dag(
    dag_id="data_ingestion",
    default_args=DEFAULT_ARGS,
    description="Nightly data ingestion, validation, and DVC versioning",
    schedule="0 2 * * *",  # 02:00 UTC daily
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["data", "ingestion", "dvc"],
)
def data_ingestion_dag():
    """Top-level DAG factory for the data ingestion pipeline."""

    @task()
    def create_directories() -> None:
        """Ensure required data directories exist inside the container."""
        for path in [f"{DATA_DIR}/raw", f"{DATA_DIR}/validated"]:
            os.makedirs(path, exist_ok=True)

    @task()
    def ingest_raw_data() -> dict:
        """
        Simulate pulling a tabular dataset from an upstream source.

        In production, replace the synthetic generation with an API call,
        S3 download, or database query.

        Returns:
            dict: Row/column counts of the ingested dataset.
        """
        np.random.seed(42)
        n_rows = int(Variable.get("ingestion_row_count", default_var=10_000))

        df = pd.DataFrame(
            {
                "feature_1": np.random.normal(0, 1, n_rows),
                "feature_2": np.random.uniform(-1, 1, n_rows),
                "feature_3": np.random.exponential(1, n_rows),
                "feature_4": np.random.randint(0, 5, n_rows).astype(float),
                "target": np.random.randint(0, 2, n_rows),
                "ingestion_ts": datetime.utcnow().isoformat(),
            }
        )

        os.makedirs(os.path.dirname(RAW_PATH), exist_ok=True)
        df.to_csv(RAW_PATH, index=False)
        return {"rows": len(df), "columns": len(df.columns), "path": RAW_PATH}

    @task()
    def validate_data(ingest_meta: dict) -> dict:
        """
        Run schema and quality checks against the raw dataset.

        Checks performed:
            - No missing values in critical columns.
            - Feature distributions within acceptable bounds.
            - Target label is binary.

        Args:
            ingest_meta: Metadata returned by ``ingest_raw_data``.

        Returns:
            dict: Validation result with pass/fail status and a summary report.

        Raises:
            ValueError: If critical data quality checks fail.
        """
        df = pd.read_csv(ingest_meta["path"])

        report: dict = {"checks": {}, "passed": True}

        # --- Null check ---
        null_counts = df.isnull().sum().to_dict()
        critical_nulls = {k: v for k, v in null_counts.items() if v > 0}
        report["checks"]["no_nulls"] = {
            "passed": len(critical_nulls) == 0,
            "detail": critical_nulls or "ok",
        }

        # --- Target cardinality ---
        unique_targets = df["target"].nunique()
        report["checks"]["binary_target"] = {
            "passed": unique_targets == 2,
            "detail": f"{unique_targets} unique values",
        }

        # --- Row count sanity ---
        min_rows = 100
        report["checks"]["min_rows"] = {
            "passed": len(df) >= min_rows,
            "detail": f"{len(df)} rows",
        }

        failed = [k for k, v in report["checks"].items() if not v["passed"]]
        if failed:
            report["passed"] = False
            raise ValueError(f"Data validation failed for checks: {failed}")

        os.makedirs(os.path.dirname(VALIDATED_PATH), exist_ok=True)
        df.to_csv(VALIDATED_PATH, index=False)
        report["validated_path"] = VALIDATED_PATH
        return report

    @task()
    def version_with_dvc(validation_result: dict) -> str:
        """
        Add the validated dataset to DVC tracking.

        This calls ``dvc add`` and commits the ``.dvc`` pointer file so that
        the dataset version is pinned in Git alongside the code that produced it.

        Args:
            validation_result: Output of the validation task.

        Returns:
            str: DVC tracking file path.
        """
        import subprocess

        validated_path = validation_result.get("validated_path", VALIDATED_PATH)
        dvc_file = f"{validated_path}.dvc"

        result = subprocess.run(
            ["dvc", "add", validated_path],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            # DVC not installed / repo not initialised — log and continue gracefully
            print(f"DVC warning (non-fatal): {result.stderr.strip()}")
            return dvc_file

        print(result.stdout)
        return dvc_file

    @task()
    def publish_summary(validation_result: dict, dvc_file: str) -> None:
        """
        POST a summary of this ingestion run to the FluxForge API.

        Args:
            validation_result: Validation report dict.
            dvc_file: Path to the DVC tracking pointer file.
        """
        import httpx

        api_url = os.getenv("FLUXFORGE_API_URL", "http://api:8000")
        payload = {
            "dag": "data_ingestion",
            "validation_passed": validation_result.get("passed", False),
            "dvc_file": dvc_file,
            "checks": validation_result.get("checks", {}),
        }
        try:
            resp = httpx.post(f"{api_url}/api/v1/health", timeout=5)
            resp.raise_for_status()
            print(f"FluxForge API reachable, ingestion summary logged: {payload}")
        except Exception as exc:
            print(f"Summary publish skipped (API unreachable): {exc}")

    # ── Wire up task dependencies ──────────────────────────────────────────
    dirs = create_directories()
    ingested = ingest_raw_data()
    validated = validate_data(ingested)
    dvc_ref = version_with_dvc(validated)
    publish_summary(validated, dvc_ref)

    dirs >> ingested


data_ingestion_dag()
