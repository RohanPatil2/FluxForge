#!/usr/bin/env bash
# Quick health check script — can be run from host or inside the container.
set -euo pipefail

API_URL="${FLUXFORGE_API_URL:-http://localhost:8000}"
AIRFLOW_URL="${AIRFLOW_API_URL:-http://localhost:8080}"
MLFLOW_URL="${MLFLOW_TRACKING_URI:-http://localhost:5000}"

pass=0
fail=0

check() {
    local name="$1"
    local url="$2"
    if curl -sf --max-time 5 "$url" > /dev/null 2>&1; then
        echo "  [OK]  $name ($url)"
        pass=$((pass + 1))
    else
        echo "  [FAIL] $name ($url)"
        fail=$((fail + 1))
    fi
}

echo "FluxForge Health Check"
echo "────────────────────────"
check "FluxForge API liveness"  "$API_URL/api/v1/health"
check "FluxForge API readiness" "$API_URL/api/v1/health/ready"
check "Airflow webserver"       "$AIRFLOW_URL/health"
check "MLflow tracking server"  "$MLFLOW_URL/health"
check "Prometheus metrics"      "$API_URL/metrics"

echo "────────────────────────"
echo "Passed: $pass  Failed: $fail"
[ "$fail" -eq 0 ]
