$ErrorActionPreference = 'Stop'
$port = if ($env:CONNECT_PORT) { $env:CONNECT_PORT } else { 18083 }
foreach ($name in @('outbox', 'raw-cdc')) {
    $uri = "http://127.0.0.1:$port/connectors/$name"
    $file = Join-Path $PSScriptRoot "../connectors/$name.json"
    Invoke-RestMethod -Method Put -Uri "$uri/config" -ContentType 'application/json' -InFile $file -TimeoutSec 30 | Out-Null
    $deadline = [DateTime]::UtcNow.AddSeconds(60)
    do {
        $response = Invoke-WebRequest -Uri "$uri/status" -TimeoutSec 10 -SkipHttpErrorCheck
        if ($response.StatusCode -eq 404 -and [DateTime]::UtcNow -lt $deadline) {
            Start-Sleep -Seconds 2
            continue
        }
        if ($response.StatusCode -ne 200) { throw "$name status returned HTTP $($response.StatusCode)" }
        $state = $response.Content | ConvertFrom-Json
        $tasks = @($state.tasks)
        $failed = @($tasks | Where-Object state -eq 'FAILED')
        if ($state.connector.state -eq 'FAILED' -or $failed.Count) {
            throw ($state | ConvertTo-Json -Depth 8)
        }
        if ($state.connector.state -eq 'RUNNING' -and $tasks.Count -eq 1 -and $tasks[0].state -eq 'RUNNING') {
            Write-Output "$name RUNNING"
            break
        }
        if ([DateTime]::UtcNow -ge $deadline) { throw "$name did not become ready" }
        Start-Sleep -Seconds 2
    } while ($true)
}
