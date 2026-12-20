#!/usr/bin/env bash
# Verify ClickHouse bronze/silver/gold counts, reconciliation, and dbt tests.
# Exits non-zero on any mismatch or test failure.
set -euo pipefail

EXPECTED_ROWS=2259

ch_query() {
  local q="$1"
  docker exec br-medallion-clickhouse bash -lc \
    "clickhouse-client --user \"\$CLICKHOUSE_USER\" --password \"\$CLICKHOUSE_PASSWORD\" --query \"$q\""
}

echo "============================================================"
echo " Baserow ELT Medallion Verification"
echo "============================================================"

echo ""
echo "[1/4] ClickHouse Row Counts"
tables=(
  "bronze.emails_baserow"
  "silver.emails_baserow"
  "silver.emails_baserow_rejected"
  "gold.baserow_daily_email_volume"
  "gold.baserow_product_satisfaction"
  "gold.baserow_email_type_breakdown"
  "gold.baserow_thread_summary"
  "gold.baserow_pipeline_health"
  "gold.baserow_source_reconciliation"
)

for t in "${tables[@]}"; do
  cnt="$(ch_query "SELECT count() FROM $t")"
  printf "  %-38s %8s\n" "$t" "$cnt"
done

bronze_distinct="$(ch_query "SELECT uniqExact(_baserow_row_id) FROM bronze.emails_baserow")"
silver_rows="$(ch_query "SELECT count() FROM silver.emails_baserow")"
silver_keys="$(ch_query "SELECT uniqExact(email_key) FROM silver.emails_baserow")"
rejected_rows="$(ch_query "SELECT count() FROM silver.emails_baserow_rejected")"
is_reconciled="$(ch_query "SELECT is_reconciled FROM gold.baserow_source_reconciliation")"

printf "  %-38s %8s\n" "bronze distinct _baserow_row_id" "$bronze_distinct"
printf "  %-38s %8s\n" "silver distinct email_key" "$silver_keys"

echo ""
echo "[2/4] Reconciliation Check (gold.baserow_source_reconciliation)"
ch_query "SELECT source_name, expected_rows, bronze_total_rows, bronze_distinct_row_ids, silver_rows, silver_distinct_email_keys, rejected_rows, is_reconciled FROM gold.baserow_source_reconciliation FORMAT PrettyCompactMonoBlock"

echo ""
echo "[3/4] Pipeline Health & Freshness (latest bronze ingestion)"
ch_query "SELECT source_name, bronze_total_rows, silver_row_count, rejected_row_count, latest_bronze_extracted_at, freshness_lag_seconds FROM gold.baserow_pipeline_health FORMAT PrettyCompactMonoBlock"

echo ""
echo "[4/4] Running dbt test suite"
docker exec br-medallion-airflow-scheduler /opt/dbt-venv/bin/dbt test \
  --project-dir /opt/airflow/dbt \
  --profiles-dir /opt/airflow/dbt \
  --no-use-colors

if [[ "$silver_rows" -ne "$EXPECTED_ROWS" ]]; then
  echo "FAIL: silver.emails_baserow has $silver_rows rows (expected $EXPECTED_ROWS)" >&2
  exit 1
fi
if [[ "$silver_keys" -ne "$EXPECTED_ROWS" ]]; then
  echo "FAIL: silver distinct email_key is $silver_keys (expected $EXPECTED_ROWS)" >&2
  exit 1
fi
if [[ "$rejected_rows" -ne 0 ]]; then
  echo "FAIL: silver.emails_baserow_rejected has $rejected_rows rows (expected 0)" >&2
  exit 1
fi
if [[ $((silver_rows + rejected_rows)) -ne "$bronze_distinct" ]]; then
  echo "FAIL: silver + rejected != distinct bronze _baserow_row_id" >&2
  exit 1
fi
if [[ "$is_reconciled" -ne 1 ]]; then
  echo "FAIL: is_reconciled is $is_reconciled (expected 1)" >&2
  exit 1
fi

echo ""
echo "ALL VERIFICATION CHECKS PASSED."
