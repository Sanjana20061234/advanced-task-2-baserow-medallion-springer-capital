# Verify ClickHouse bronze/silver/gold counts, reconciliation, and dbt tests.
# Exits non-zero on any mismatch or test failure.

$ErrorActionPreference = "Stop"

# Ensure UTF-8 rendering in Windows PowerShell 5.1 / Windows Terminal
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
chcp 65001 | Out-Null

$ExpectedRows = 2259

function Invoke-CHQuery([string]$Query) {
    # Password is read inside the ClickHouse container environment — never passed on CLI.
    # Piping SQL via stdin avoids Windows PowerShell 5.1 quote-escaping issues.
    $out = $Query | docker exec -i br-medallion-clickhouse bash -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"'
    if ($LASTEXITCODE -ne 0) {
        throw "ClickHouse query failed: $Query"
    }
    return ($out | Out-String).Trim()
}

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host " Baserow ELT Medallion Verification" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# 1. Layer row counts
$tables = @(
    "bronze.emails_baserow",
    "silver.emails_baserow",
    "silver.emails_baserow_rejected",
    "gold.baserow_daily_email_volume",
    "gold.baserow_product_satisfaction",
    "gold.baserow_email_type_breakdown",
    "gold.baserow_thread_summary",
    "gold.baserow_pipeline_health",
    "gold.baserow_source_reconciliation"
)

Write-Host "`n[1/4] ClickHouse Row Counts" -ForegroundColor Yellow
$counts = @{}
foreach ($t in $tables) {
    $c = [int](Invoke-CHQuery "SELECT count() FROM $t")
    $counts[$t] = $c
    Write-Host ("  {0,-38} {1,8}" -f $t, $c)
}

$bronzeDistinct = [int](Invoke-CHQuery "SELECT uniqExact(_baserow_row_id) FROM bronze.emails_baserow")
$silverDistinctKeys = [int](Invoke-CHQuery "SELECT uniqExact(email_key) FROM silver.emails_baserow")
Write-Host ("  {0,-38} {1,8}" -f "bronze distinct _baserow_row_id", $bronzeDistinct)
Write-Host ("  {0,-38} {1,8}" -f "silver distinct email_key", $silverDistinctKeys)

# 2. Reconciliation check
Write-Host "`n[2/4] Reconciliation Check (gold.baserow_source_reconciliation)" -ForegroundColor Yellow
$recon = Invoke-CHQuery "SELECT source_name, expected_rows, bronze_total_rows, bronze_distinct_row_ids, silver_rows, silver_distinct_email_keys, rejected_rows, is_reconciled FROM gold.baserow_source_reconciliation FORMAT PrettyCompactMonoBlock"
Write-Host $recon

$isReconciled = [int](Invoke-CHQuery "SELECT is_reconciled FROM gold.baserow_source_reconciliation")

# 3. Pipeline freshness check
Write-Host "`n[3/4] Pipeline Health & Freshness (latest bronze ingestion)" -ForegroundColor Yellow
$health = Invoke-CHQuery "SELECT source_name, bronze_total_rows, silver_row_count, rejected_row_count, latest_bronze_extracted_at, freshness_lag_seconds FROM gold.baserow_pipeline_health FORMAT PrettyCompactMonoBlock"
Write-Host $health

# 4. Run full dbt test suite inside Airflow scheduler container
Write-Host "`n[4/4] Running dbt test suite" -ForegroundColor Yellow
docker exec br-medallion-airflow-scheduler /opt/dbt-venv/bin/dbt test `
    --project-dir /opt/airflow/dbt `
    --profiles-dir /opt/airflow/dbt `
    --no-use-colors
if ($LASTEXITCODE -ne 0) {
    Write-Host "`nFAILED: dbt test returned non-zero exit code." -ForegroundColor Red
    exit 1
}

# Final assertions
$failed = $false
if ($counts["silver.emails_baserow"] -ne $ExpectedRows) {
    Write-Host "FAIL: silver.emails_baserow has $($counts['silver.emails_baserow']) rows (expected $ExpectedRows)" -ForegroundColor Red
    $failed = $true
}
if ($silverDistinctKeys -ne $ExpectedRows) {
    Write-Host "FAIL: silver distinct email_key is $silverDistinctKeys (expected $ExpectedRows)" -ForegroundColor Red
    $failed = $true
}
if ($counts["silver.emails_baserow_rejected"] -ne 0) {
    Write-Host "FAIL: silver.emails_baserow_rejected has $($counts['silver.emails_baserow_rejected']) rows (expected 0)" -ForegroundColor Red
    $failed = $true
}
if (($counts["silver.emails_baserow"] + $counts["silver.emails_baserow_rejected"]) -ne $bronzeDistinct) {
    Write-Host "FAIL: silver + rejected != distinct bronze _baserow_row_id" -ForegroundColor Red
    $failed = $true
}
if ($isReconciled -ne 1) {
    Write-Host "FAIL: gold.baserow_source_reconciliation.is_reconciled is $isReconciled (expected 1)" -ForegroundColor Red
    $failed = $true
}

if ($failed) {
    exit 1
}

Write-Host "`nALL VERIFICATION CHECKS PASSED." -ForegroundColor Green
exit 0
