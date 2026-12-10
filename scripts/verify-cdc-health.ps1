param([switch]$ConfirmLab, [switch]$ObserveMonitoring)
$ErrorActionPreference = 'Stop'
if (-not $ConfirmLab) { throw 'Supply -ConfirmLab to inject a reversible transform failure in local raw-cdc' }
$connectPort = if ($env:CONNECT_PORT) { $env:CONNECT_PORT } else { 18083 }
$orderPort = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
$uri = "http://127.0.0.1:$connectPort/connectors/raw-cdc"
$config = Invoke-RestMethod "$uri/config" -TimeoutSec 10
$original = $config | ConvertTo-Json -Depth 8 -Compress
if ($config.transforms) { throw 'raw-cdc already defines transforms; use the standard development connector for this lab' }
$config | Add-Member -NotePropertyName transforms -NotePropertyValue 'failFixture'
$config | Add-Member -NotePropertyName 'transforms.failFixture.type' -NotePropertyValue 'org.apache.kafka.connect.transforms.ExtractField$Value'
$config | Add-Member -NotePropertyName 'transforms.failFixture.field' -NotePropertyValue '__absent_lab_field__'
$fixture = $config | ConvertTo-Json -Depth 8 -Compress
function Wait-ForConnector([string]$State) {
    $deadline = [DateTime]::UtcNow.AddSeconds(35)
    do {
        $status = Invoke-RestMethod "$uri/status" -TimeoutSec 4
        if ($status.connector.state -eq $State) {
            if ($State -eq 'STOPPED' -and @($status.tasks).Count -eq 0) { return }
            if ($State -eq 'RUNNING' -and $status.tasks.state -contains 'RUNNING') { return }
        }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Connector did not reach $State" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

function Assert-Monitor([guid]$Id, [bool]$Firing) {
    $port = if ($env:CDC_PROM_PORT) { $env:CDC_PROM_PORT } else { 19090 }
    & "$PSScriptRoot/monitor-cdc.ps1" -OrderId $Id -MaxMissingSeconds 0 -Samples 1
    $deadline = [DateTime]::UtcNow.AddSeconds(12)
    do {
        $result = Invoke-RestMethod "http://127.0.0.1:$port/api/v1/alerts" -TimeoutSec 3
        $alerts = @($result.data.alerts | Where-Object state -eq 'firing' | ForEach-Object { $_.labels.alertname })
        $lagResult = Invoke-RestMethod "http://127.0.0.1:$port/api/v1/query?query=cdc_kafka_lag" -TimeoutSec 3
        $lag = @($lagResult.data.result)
        $source = $alerts -contains 'CdcSourceStopped'
        $projection = $alerts -contains 'CdcProjectionOverdue'
        if ($source -eq $Firing -and $projection -eq $Firing -and $lag.Count -eq 1 -and $lag[0].value[1] -eq '0') {
            "Prometheus verified Kafka Lag=0 with both CDC alerts firing=$Firing"
            return
        }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Unexpected monitoring state: $alerts" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

Wait-ForConnector RUNNING
$order = $null
try {
    Invoke-RestMethod -Method Put -Uri "$uri/stop" -TimeoutSec 10 | Out-Null
    Wait-ForConnector STOPPED
    Invoke-RestMethod -Method Put -Uri "$uri/config" -ContentType 'application/json' -Body $fixture -TimeoutSec 15 | Out-Null
    Invoke-RestMethod -Method Put -Uri "$uri/resume" -TimeoutSec 10 | Out-Null
    Wait-ForConnector RUNNING
    $order = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$orderPort/orders" -ContentType 'application/json' -Body '{"amount":33.21,"currency":"TWD"}' -TimeoutSec 10
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    do {
        $bad = & "$PSScriptRoot/check-cdc-health.ps1" -OrderId $order.orderId -MaxMissingSeconds 0 -ReportOnly
        if ($bad.sourceState -eq 'FAILED' -and $null -ne $bad.kafkaLag -and $bad.kafkaLag -eq 0 -and
            -not $bad.projectionMatches -and $bad.alerts -contains 'PROJECTION_OVERDUE') { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw ($bad | ConvertTo-Json -Compress) }
        Start-Sleep -Milliseconds 500
    } while ($true)
    $report = pwsh -NoProfile -File "$PSScriptRoot/check-cdc-health.ps1" -OrderId $order.orderId -MaxMissingSeconds 0
    if ($LASTEXITCODE -ne 2) { throw 'Unhealthy status must exit 2' }
    Write-Output ($report | ConvertFrom-Json | ConvertTo-Json -Compress)
    if ($ObserveMonitoring) { Assert-Monitor $order.orderId $true }
} finally {
    Invoke-RestMethod -Method Put -Uri "$uri/config" -ContentType 'application/json' -Body $original -TimeoutSec 15 | Out-Null
    Invoke-RestMethod -Method Put -Uri "$uri/resume" -TimeoutSec 10 | Out-Null
}

$deadline = [DateTime]::UtcNow.AddSeconds(50)
do {
    $good = & "$PSScriptRoot/check-cdc-health.ps1" -OrderId $order.orderId -MaxMissingSeconds 0 -ReportOnly
    if ($good.sourceState -eq 'RUNNING' -and $good.projectionMatches -and $null -ne $good.kafkaLag -and
        $good.kafkaLag -eq 0 -and -not $good.alerts.Count) { break }
    if ([DateTime]::UtcNow -ge $deadline) { throw ($good | ConvertTo-Json -Compress) }
    Start-Sleep -Milliseconds 500
} while ($true)
$report = pwsh -NoProfile -File "$PSScriptRoot/check-cdc-health.ps1" -OrderId $order.orderId -MaxMissingSeconds 0
if ($LASTEXITCODE -ne 0) { throw 'Recovered status must exit 0' }
Write-Output ($report | ConvertFrom-Json | ConvertTo-Json -Compress)

if ($ObserveMonitoring) { Assert-Monitor $order.orderId $false }
