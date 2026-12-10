$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
docker compose -f $compose up -d --wait --wait-timeout 180
if ($LASTEXITCODE -ne 0) { throw 'Compose startup failed. Inspect docker compose logs.' }
foreach ($migration in @('02-projection.sql', '03-saga.sql', '04-reliability.sql', '05-ordered.sql',
 '06-payment-unknown.sql', '07-backpressure.sql', '08-db-crash.sql', '09-payment-rejection.sql', '10-backfill.sql')) {
    Get-Content -Raw (Join-Path $PSScriptRoot "../infra/mysql/$migration") |
     docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce shop
    if ($LASTEXITCODE -ne 0) { throw "Schema setup failed at $migration" }
}
& "$PSScriptRoot/init-topics.ps1"
& "$PSScriptRoot/register-connectors.ps1"
