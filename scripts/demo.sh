#!/usr/bin/env bash
# One-command demo for Bash (Linux / macOS / Git Bash / WSL):
# 1. Generates .env (if missing)
# 2. Starts Docker Compose stack and seeds Baserow
# 3. Triggers Airflow DAG `baserow_to_clickhouse` and waits for success
# 4. Runs scripts/verify.sh
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ ! -f ".env" ]]; then
  echo "[demo] Creating .env via scripts/generate_env.py ..."
  python3 scripts/generate_env.py
fi

echo "[demo] Starting Docker Compose stack..."
docker compose up -d --build

echo "[demo] Waiting for baserow-seed to finish..."
SEED_EXIT="$(docker wait br-medallion-baserow-seed)"
if [[ "$SEED_EXIT" -ne 0 ]]; then
  docker logs --tail 60 br-medallion-baserow-seed
  echo "baserow-seed failed with exit code $SEED_EXIT" >&2
  exit 1
fi
docker logs --tail 15 br-medallion-baserow-seed

echo "[demo] Waiting for Airflow scheduler health..."
for _ in $(seq 1 40); do
  STATUS="$(docker inspect -f '{{.State.Health.Status}}' br-medallion-airflow-scheduler 2>/dev/null || true)"
  if [[ "$STATUS" == "healthy" ]]; then
    break
  fi
  sleep 5
done
if [[ "${STATUS:-}" != "healthy" ]]; then
  echo "Airflow scheduler did not become healthy (status=${STATUS:-unknown})" >&2
  exit 1
fi

echo "[demo] Unpausing and triggering DAG: baserow_to_clickhouse ..."
docker exec br-medallion-airflow-scheduler airflow dags unpause baserow_to_clickhouse >/dev/null
RUN_ID="demo_$(date -u +%Y%m%dT%H%M%S)"
docker exec br-medallion-airflow-scheduler airflow dags trigger --run-id "$RUN_ID" baserow_to_clickhouse

echo "[demo] Waiting for DAG run '$RUN_ID' to complete..."
FINAL_STATE=""
for _ in $(seq 1 120); do
  STATE="$(docker exec br-medallion-airflow-scheduler airflow dags list-runs -d baserow_to_clickhouse -o json 2>/dev/null \
    | python3 -c "import json,sys; runs=json.load(sys.stdin); print(next((r['state'] for r in runs if r.get('run_id')=='$RUN_ID'), ''))" || true)"
  if [[ "$STATE" == "success" || "$STATE" == "failed" ]]; then
    FINAL_STATE="$STATE"
    break
  fi
  sleep 5
done

echo "[demo] DAG run '$RUN_ID' finished with state: $FINAL_STATE"
if [[ "$FINAL_STATE" != "success" ]]; then
  echo "DAG run did not succeed. Check Airflow UI at http://localhost:28080" >&2
  exit 1
fi

"$REPO_ROOT/scripts/verify.sh"
