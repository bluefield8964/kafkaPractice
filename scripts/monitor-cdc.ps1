param(
    [Parameter(Mandatory)][guid]$OrderId,
    [ValidateRange(1,3600)][int]$Samples = 60,
    [ValidateRange(1,60)][int]$IntervalSeconds = 2,
    [ValidateRange(0,3600)][int]$MaxMissingSeconds = 15
)
$ErrorActionPreference = 'Stop'
$directory = Join-Path $PSScriptRoot '../infra/monitor/runtime'
New-Item -ItemType Directory -Force $directory | Out-Null
$target = Join-Path $directory 'metrics'
for ($sample = 0; $sample -lt $Samples; $sample++) {
    $report = & "$PSScriptRoot/check-cdc-health.ps1" -OrderId $OrderId -MaxMissingSeconds $MaxMissingSeconds -ReportOnly
    $lag = if ($null -eq $report.kafkaLag) { 'NaN' } else { $report.kafkaLag }
    $missing = if ($report.projectionMatches) { 0 } else { $report.orderAgeSeconds }
    $lines = @(
        "cdc_probe_timestamp_seconds $([DateTimeOffset]::UtcNow.ToUnixTimeSeconds())"
        "cdc_source_running $([int]($report.sourceState -eq 'RUNNING'))"
        "cdc_kafka_lag $lag"
        "cdc_projection_matches $([int]$report.projectionMatches)"
        "cdc_projection_overdue $([int]($report.alerts -contains 'PROJECTION_OVERDUE'))"
        "cdc_projection_missing_seconds $missing"
    )
    $temp = Join-Path $directory "metrics-$([guid]::NewGuid()).tmp"
    [IO.File]::WriteAllText($temp, ($lines -join [char]10) + [char]10)
    [IO.File]::Move($temp, $target, $true)
    if ($sample + 1 -lt $Samples) { Start-Sleep -Seconds $IntervalSeconds }
}
