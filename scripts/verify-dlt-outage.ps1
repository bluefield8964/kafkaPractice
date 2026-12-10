$ErrorActionPreference = 'Stop'
$root = Join-Path $PSScriptRoot '..'
$compose = Join-Path $root 'infra/compose.yaml'
$run = "lab.dlt-outage.$([guid]::NewGuid())"
$inputTopic = "$run.input"
$dlt = "$run.dlt"
$group = "$run.group"
$bootstrap = 'kafka:29092'
$runtime = Join-Path ([IO.Path]::GetTempPath()) "$run.jar"
$stdout = "$runtime.out.log"
$stderr = "$runtime.err.log"
$process = $null

function New-LabTopic([string]$Topic) {
    docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server $bootstrap --create --topic $Topic --partitions 1 --replication-factor 1 --config retention.ms=3600000
    if ($LASTEXITCODE -ne 0) { throw "Could not create $Topic" }
}

function Send-Lab([guid]$Key, [string]$Mode) {
    $body = @{eventId = $Key.ToString(); mode = $Mode} | ConvertTo-Json -Compress
    "$Key`t$body" | docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $bootstrap --topic $inputTopic --sync --property parse.key=true
    if ($LASTEXITCODE -ne 0) { throw 'Fixture send failed' }
}

function Get-Commit {
    $output = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server $bootstrap --group $group --describe 2>$null
    $row = $output | Where-Object { $_ -match "^\s*$([regex]::Escape($group))\s+$([regex]::Escape($inputTopic))\s+0\s+" } | Select-Object -First 1
    if ($row) {
        $value = ($row.Trim() -split '\s+')[3]
        if ($value -match '^\d+$') { return [long]$value }
    }
    return -1
}

function Wait-ForCommit([long]$Offset) {
    $deadline = [DateTime]::UtcNow.AddSeconds(50)
    do {
        if ($process.HasExited) { throw "Reliability worker exited with code $($process.ExitCode)" }
        if ((Get-Commit) -eq $Offset) { return }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Commit did not reach offset $Offset" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

try {
    New-LabTopic $inputTopic
    Copy-Item -LiteralPath (Join-Path $root 'order-service/target/order-service-1.0.0-SNAPSHOT.jar') -Destination $runtime
    $process = Start-Process -FilePath java -ArgumentList @('-jar', ('"' + $runtime + '"'), '--server.port=0',
        '--spring.kafka.listener.auto-startup=false', '--lab.reliability.auto-startup=true',
        "--lab.reliability.input=$inputTopic", "--lab.reliability.dlt=$dlt", "--lab.reliability.group=$group") -WindowStyle Hidden -PassThru -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    Send-Lab ([guid]::NewGuid()) ok
    Wait-ForCommit 1
    $poison = [guid]::NewGuid()
    Send-Lab $poison poison
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    do {
        if ($process.HasExited) { throw "Reliability worker exited with code $($process.ExitCode)" }
        $outage = Select-String -LiteralPath $stdout,$stderr -Pattern 'Dead-letter publication failed|Dead-letter.*failed|Topic .* not present in metadata' -Quiet
        if ($outage) { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Did not observe the DLT publication failure' }
        Start-Sleep -Milliseconds 500
    } while ($true)
    if ((Get-Commit) -ne 1) { throw 'Source committed the failed record before DLT recovery' }
    'Observed DLT publication failure; committed next offset remained 1'

    New-LabTopic $dlt
    Wait-ForCommit 2
    $rows = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --topic $dlt --partition 0 --offset earliest --max-messages 1 --timeout-ms 10000 --property print.key=true
    if ($LASTEXITCODE -ne 0 -or ($rows -join '') -notlike "$poison*") { throw 'Recovered DLT record did not match the original key' }
    'DLT became writable; original poison message was isolated and source committed next offset 2'
} finally {
    if ($process -and -not $process.HasExited) {
        Stop-Process -Id $process.Id
        $process.WaitForExit()
    }
    foreach ($file in @($runtime, $stdout, $stderr)) {
        if (Test-Path -LiteralPath $file) { Remove-Item -LiteralPath $file -ErrorAction SilentlyContinue }
    }
}
