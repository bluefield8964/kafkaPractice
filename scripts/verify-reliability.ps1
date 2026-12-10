$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$temporary = [guid]::NewGuid().ToString()
$poison = [guid]::NewGuid().ToString()
$invalidJson = [guid]::NewGuid().ToString()
$binary = [guid]::NewGuid().ToString()
$loop = [guid]::NewGuid().ToString()
$records = @(
    "$temporary`t{""eventId"":""$temporary"",""mode"":""transient""}",
    "$poison`t{""eventId"":""$poison"",""mode"":""poison""}",
    "$invalidJson`t{not-json"
)
$records | docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic lab.reliability.input --property parse.key=true
if ($LASTEXITCODE -ne 0) { throw 'Reliability lab publication failed' }

Push-Location (Join-Path $PSScriptRoot '..')
try {
    if ($env:KAFKA_PORT -and -not $env:LAB_BOOTSTRAP_SERVERS) {
        $env:LAB_BOOTSTRAP_SERVERS = "localhost:$($env:KAFKA_PORT)"
    }
    mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=invalid-bytes $binary $loop"
    if ($LASTEXITCODE -ne 0) { throw 'Invalid UTF-8 fixture publication failed' }
} finally {
    Pop-Location
}

function Wait-ForProcessed([string]$Id) {
    $deadline = [DateTime]::UtcNow.AddSeconds(20)
    do {
        $count = docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce -N shop -e "SELECT COUNT(*) FROM lab_reliability_processed WHERE event_id = '$Id'"
        if ($LASTEXITCODE -ne 0) { throw 'Lab ledger query failed' }
        if ($count -eq '1') { return }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Event $Id was not processed" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

Wait-ForProcessed $temporary
$deadLetters = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic lab.reliability.dlt --from-beginning --timeout-ms 5000 --property print.partition=true --property print.offset=true --property print.key=true 2>$null
foreach ($id in @($poison, $invalidJson, $binary, $loop)) {
    $entry = $deadLetters | Where-Object { $_ -match "\s${id}\s" } | Select-Object -First 1
    $location = [regex]::Match([string]$entry, 'Partition:\s*(\d+)\s+Offset:\s*(\d+)')
    if (-not $location.Success) { throw "No dead letter coordinates for $id" }
    $partition = [int]$location.Groups[1].Value
    $offset = [long]$location.Groups[2].Value
    if ($id -eq $loop) {
        $port = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
        $response = Invoke-WebRequest -Method Post -Uri "http://127.0.0.1:$port/lab/reliability/replay/$partition/$offset" -TimeoutSec 15 -SkipHttpErrorCheck
        if ($response.StatusCode -ne 409) { throw "Replay loop guard returned HTTP $($response.StatusCode)" }
        Write-Output "$id retained the replay marker and was rejected by the loop guard"
        continue
    }
    foreach ($attempt in 1..2) {
        $result = & "$PSScriptRoot/replay-dlt.ps1" -Partition $partition -Offset $offset -ConfirmLab
        if ($result.eventId -ne $id) { throw 'Replay changed the event ID' }
    }
    $deadline = [DateTime]::UtcNow.AddSeconds(20)
    do {
        $group = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group lab-reliability-worker
        if ($LASTEXITCODE -ne 0) { throw 'Lab group offset query failed' }
        $line = $group | Where-Object { $_ -match "^\s*lab-reliability-worker\s+lab\.reliability\.input\s+$partition\s+" } | Select-Object -First 1
        $columns = ([string]$line).Trim() -split '\s+'
        if ($columns.Length -gt 3 -and $columns[3] -match '^\d+$' -and [long]$columns[3] -gt $result.offset) { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Second replay was not committed for $id" }
        Start-Sleep -Milliseconds 500
    } while ($true)
    Wait-ForProcessed $id
    Write-Output "$id was quarantined at $partition/$offset, repaired and processed"
}
Write-Output "$temporary recovered after transient failure"
