param(
    [Parameter(Mandatory)][guid]$OrderId,
    [ValidateRange(0,3600)][int]$MaxMissingSeconds = 15,
    [ValidateRange(0,2147483647)][int]$MaxKafkaLag = 1000,
    [switch]$ReportOnly
)
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$connectPort = if ($env:CONNECT_PORT) { $env:CONNECT_PORT } else { 18083 }
$uri = "http://127.0.0.1:$connectPort/connectors/raw-cdc"
$sourceState = 'UNREACHABLE'
$position = $null
try {
    $source = Invoke-RestMethod "$uri/status" -TimeoutSec 4
    $tasks = @($source.tasks)
    $sourceState = if ($source.connector.state -eq 'FAILED' -or $tasks.state -contains 'FAILED') { 'FAILED' }
        elseif ($source.connector.state -eq 'RUNNING' -and $tasks.Count -eq 1 -and $tasks[0].state -eq 'RUNNING') { 'RUNNING' }
        else { 'NOT_RUNNING' }
    $position = (Invoke-RestMethod "$uri/offsets" -TimeoutSec 4).offsets | Select-Object -First 1
} catch {
    # Keep reporting Kafka and MySQL measurements when Connect cannot be reached.
}

$lines = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group commerce-raw-cdc-projection 2>$null
$lag = $null
if ($LASTEXITCODE -eq 0) {
    $rows = @($lines | Where-Object { $_ -match '^\s*commerce-raw-cdc-projection\s+mysql\.shop\.orders\s+' })
    $values = @($rows | ForEach-Object { ($_.Trim() -split '\s+')[5] })
    if ($values.Count -gt 0 -and @($values | Where-Object { $_ -notmatch '^\d+$' }).Count -eq 0) {
        $lag = [long](($values | ForEach-Object { [long]$_ } | Measure-Object -Sum).Sum)
    }
}

$sql = @"
SELECT CONCAT(TIMESTAMPDIFF(SECOND, o.created_at, CURRENT_TIMESTAMP(6)), ':',
              IF(p.id IS NOT NULL AND p.amount = o.amount AND p.currency = o.currency AND p.version = o.version, 1, 0))
FROM orders o LEFT JOIN order_projection p ON p.id = o.id WHERE o.id = '$OrderId'
"@
$row = docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce -N shop -e $sql
if ($LASTEXITCODE -ne 0 -or $row -notmatch '^\d+:[01]$') { throw "Cannot reconcile order $OrderId" }
$seconds, $match = $row -split ':'
$matched = $match -eq '1'
$alerts = @(
    if ($sourceState -ne 'RUNNING') { 'SOURCE_STOPPED' }
    if (-not $position.offset.file) { 'SOURCE_OFFSET_UNKNOWN' }
    if ($null -eq $lag) { 'KAFKA_LAG_UNKNOWN' }
    elseif ($lag -gt $MaxKafkaLag) { 'KAFKA_BACKLOG' }
    if (-not $matched -and [int]$seconds -ge $MaxMissingSeconds) { 'PROJECTION_OVERDUE' }
)
$result = [pscustomobject]@{
    orderId = $OrderId
    sourceState = $sourceState
    sourceFile = $position.offset.file
    sourcePosition = $position.offset.pos
    kafkaLag = $lag
    projectionMatches = $matched
    orderAgeSeconds = [int]$seconds
    alerts = $alerts
}
if ($ReportOnly) { return $result }
$result | ConvertTo-Json -Depth 4
if ($alerts.Count) { exit 2 }
