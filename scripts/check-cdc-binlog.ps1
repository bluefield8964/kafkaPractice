param(
    [ValidateNotNullOrEmpty()][string[]]$Connector = @('outbox', 'raw-cdc'),
    [switch]$AssertReady
)

$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$port = if ($env:CONNECT_PORT) { $env:CONNECT_PORT } else { 18083 }
$rows = docker compose -f $compose exec -T -e MYSQL_PWD=root-lab mysql mysql -uroot --batch --skip-column-names -e 'SHOW BINARY LOGS'
if ($LASTEXITCODE -ne 0) { throw 'Could not read the MySQL binlog inventory' }
$files = @($rows | ForEach-Object { ($_ -split "`t", 2)[0] })
if ($files.Count -eq 0) { throw 'MySQL returned no binlog files' }

$reports = foreach ($name in $Connector) {
    $uri = "http://127.0.0.1:$port/connectors/$([uri]::EscapeDataString($name))"
    $status = Invoke-RestMethod "$uri/status" -TimeoutSec 5
    $offsets = @((Invoke-RestMethod "$uri/offsets" -TimeoutSec 5).offsets | Where-Object { $_ })
    $taskStates = @($status.tasks | ForEach-Object state)
    $savedFiles = @($offsets | ForEach-Object { $_.offset.file } | Where-Object { $_ } | Sort-Object -Unique)
    $missingFiles = @($savedFiles | Where-Object { $files -cnotcontains $_ })
    $unverified = $offsets.Count -eq 0 -or @($offsets | Where-Object { -not $_.offset.file }).Count -gt 0
    $state = if ($missingFiles.Count) {
        'MISSING_BINLOG'
    } elseif ($status.connector.state -ne 'RUNNING' -or $taskStates.Count -eq 0 -or
        @($taskStates | Where-Object { $_ -ne 'RUNNING' }).Count -gt 0) {
        'TASK_NOT_RUNNING'
    } elseif ($unverified) {
        'NO_FILE_CHECKPOINT'
    } else {
        'FILE_PRESENT'
    }
    [pscustomobject]@{
        Connector = $name
        ConnectorState = $status.connector.state
        TaskStates = $taskStates
        State = $state
        SavedFiles = $savedFiles
        MissingFiles = $missingFiles
        MySqlFiles = $files
    }
}
$reports
if ($AssertReady -and @($reports | Where-Object State -ne 'FILE_PRESENT').Count) {
    throw 'At least one connector lacks a verified active file checkpoint'
}
