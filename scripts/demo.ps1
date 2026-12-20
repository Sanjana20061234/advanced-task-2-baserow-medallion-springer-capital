# One-command demo for Windows 11 / PowerShell:
# 1. Generates .env (if missing)
# 2. Starts Docker Compose stack and seeds Baserow
# 3. Triggers Airflow DAG `baserow_to_clickhouse` and waits for success
# 4. Runs scripts/verify.ps1

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
chcp 65001 | Out-Null

$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

if (-not (Test-Path ".env")) {
    Write-Host "[demo] Creating .env via scripts/generate_env.py ..." -ForegroundColor Cyan
    python scripts/generate_env.py
}

Write-Host "[demo] Starting Docker Compose stack (this takes ~2-4 min on first boot)..." -ForegroundColor Cyan
docker compose up -d --build
if ($LASTEXITCODE -ne 0) { throw "docker compose up failed" }

Write-Host "[demo] Waiting for baserow-seed to finish..." -ForegroundColor Cyan
$seedExit = docker wait br-medallion-baserow-seed
if ([int]$seedExit -ne 0) {
    docker logs --tail 60 br-medallion-baserow-seed
    throw "baserow-seed failed with exit code $seedExit"
}
docker logs --tail 15 br-medallion-baserow-seed

Write-Host "[demo] Waiting for Airflow scheduler health..." -ForegroundColor Cyan
for ($i = 0; $i -lt 40; $i++) {
    $status = docker inspect -f "{{.State.Health.Status}}" br-medallion-airflow-scheduler 2>$null
    if ($status -eq "healthy") { break }
    Start-Sleep -Seconds 5
}
if ($status -ne "healthy") {
    throw "Airflow scheduler did not become healthy in time (status=$status)"
}

Write-Host "[demo] Unpausing and triggering DAG: baserow_to_clickhouse ..." -ForegroundColor Cyan
docker exec br-medallion-airflow-scheduler airflow dags unpause baserow_to_clickhouse | Out-Null
$runId = "demo_" + (Get-Date -Format "yyyyMMddTHHmmss")
docker exec br-medallion-airflow-scheduler airflow dags trigger --run-id $runId baserow_to_clickhouse
if ($LASTEXITCODE -ne 0) { throw "Failed to trigger DAG" }

Write-Host "[demo] Waiting for DAG run '$runId' to complete..." -ForegroundColor Cyan
$finalState = ""
for ($i = 0; $i -lt 120; $i++) {
    $rawJson = docker exec br-medallion-airflow-scheduler airflow dags list-runs -d baserow_to_clickhouse -o json 2>$null
    try {
        $runs = $rawJson | ConvertFrom-Json
        $match = $runs | Where-Object { $_.run_id -eq $runId } | Select-Object -First 1
        if ($match -and ($match.state -eq "success" -or $match.state -eq "failed")) {
            $finalState = $match.state
            break
        }
    } catch { }
    Start-Sleep -Seconds 5
}
Write-Host "[demo] DAG run '$runId' finished with state: $finalState" -ForegroundColor Cyan
if ($finalState -ne "success") {
    throw "DAG run '$runId' did not succeed (state=$finalState). Check Airflow UI at http://localhost:28080"
}

Write-Host "[demo] Running verification script..." -ForegroundColor Cyan
& "$PSScriptRoot\verify.ps1"
exit $LASTEXITCODE
