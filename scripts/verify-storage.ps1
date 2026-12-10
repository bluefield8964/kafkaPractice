$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.storage.yaml'
$bootstrap = 'localhost:29092'
$id = [guid]::NewGuid().ToString('N')
$project = "kafka-commerce-storage-$id"
$retention = "lab-storage-delete-$id"
$compact = "lab-storage-compact-$id"
$sizeRetention = "lab-storage-size-$id"

function Invoke-Kafka([string[]]$Arguments) {
    $output = docker compose -p $project -f $compose exec -T kafka @Arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw ($output | Out-String) }
    return $output
}

function New-Topic([string]$Topic, [string[]]$Settings) {
    $arguments = @('/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', $bootstrap, '--create',
        '--topic', $Topic, '--partitions', '1', '--replication-factor', '1')
    foreach ($setting in $Settings) { $arguments += @('--config', $setting) }
    Invoke-Kafka $arguments
}

function Write-Fixture([string]$Topic, [string[]]$Rows) {
    $out = $Rows | docker compose -p $project -f $compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $bootstrap --topic $Topic --sync --property parse.key=true --property null.marker=NULL 2>&1
    if ($LASTEXITCODE -ne 0 -or ($out | Out-String) -match 'Exception|ERROR') { throw ($out | Out-String) }
}

function Get-StartOffset([string]$Topic) {
    $result = Invoke-Kafka @('/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', $bootstrap, '--topic', $Topic, '--time', 'earliest')
    $row = $result | Where-Object { $_ -like "${Topic}:0:*" } | Select-Object -First 1
    if (-not $row) { throw "Log-start offset missing for $Topic" }
    return [long](($row -split ':')[-1])
}

try {
    docker compose -p $project -f $compose up -d --wait --wait-timeout 90
    if ($LASTEXITCODE -ne 0) { throw 'Storage broker did not start' }

    New-Topic $retention @('cleanup.policy=delete', 'segment.bytes=4096', 'index.interval.bytes=1', 'retention.ms=600000', 'file.delete.delay.ms=1000')
    $payload = 'x' * 2000
    Write-Fixture $retention @(1..16 | ForEach-Object { "row-$_`t$payload" })
    $directory = "/var/lib/kafka/data/$retention-0"
    $files = Invoke-Kafka @('ls', '-1', $directory)
    if (@($files | Where-Object { $_ -match '^\d+\.log$' }).Count -lt 2) { throw 'Expected segment roll' }
    $index = @($files | Where-Object { $_ -match '^\d+\.index$' })[0]
    $timeIndex = @($files | Where-Object { $_ -match '^\d+\.timeindex$' })[0]
    if (-not $index -or -not $timeIndex) { throw 'Missing offset or time index' }
    $first = @($files | Where-Object { $_ -match '^\d+\.log$' })[0]
    $null = Invoke-Kafka @('/opt/kafka/bin/kafka-dump-log.sh', '--files', "$directory/$index,$directory/$timeIndex", '--index-sanity-check')
    $dump = Invoke-Kafka @('/opt/kafka/bin/kafka-dump-log.sh', '--files', "$directory/$first", '--deep-iteration')
    if (($dump | Out-String) -notmatch 'offset: 0') { throw 'Log dump missing first record' }
    if ((Get-StartOffset $retention) -ne 0) { throw 'Initial log start was not 0' }

    Invoke-Kafka @('/opt/kafka/bin/kafka-configs.sh', '--bootstrap-server', $bootstrap, '--entity-type', 'topics', '--entity-name', $retention, '--alter', '--add-config', 'retention.ms=500')
    $deadline = [DateTime]::UtcNow.AddSeconds(20)
    do {
        $start = Get-StartOffset $retention
        if ($start -gt 0) { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Retention did not advance log start' }
        Start-Sleep -Milliseconds 500
    } while ($true)
    $expired = docker compose -p $project -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --topic $retention --partition 0 --offset 0 --consumer-property auto.offset.reset=none --max-messages 1 --timeout-ms 4000 2>&1
    if (($expired | Out-String) -notmatch 'OffsetOutOfRangeException') { throw 'Expected an explicit expired-offset error' }
    "Segments rolled; offset and time indexes inspected; retention advanced start from 0 to $start and rejected offset 0"

    $timed = "lab-storage-timed-$id"
    $control = "lab-storage-control-$id"
    $rollSettings = @('cleanup.policy=delete', 'segment.bytes=1048576', 'segment.ms=86400000',
        'segment.jitter.ms=0', 'retention.ms=-1', 'retention.bytes=-1')
    foreach ($name in @($timed, $control)) {
        New-Topic $name $rollSettings
        Write-Fixture $name @("before`tfirst")
        $files = Invoke-Kafka @('ls', '-1', "/var/lib/kafka/data/$name-0")
        if (@($files | Where-Object { $_ -match '^\d+\.log$' }).Count -ne 1) {
            throw "Expected one initial segment for $name"
        }
    }
    Invoke-Kafka @('/opt/kafka/bin/kafka-configs.sh', '--bootstrap-server', $bootstrap, '--entity-type', 'topics',
        '--entity-name', $timed, '--alter', '--add-config', 'segment.ms=1000')
    Start-Sleep -Milliseconds 1200
    foreach ($name in @($timed, $control)) {
        Write-Fixture $name @("after`tsecond")
    }
    $timedFiles = @(Invoke-Kafka @('ls', '-1', "/var/lib/kafka/data/$timed-0") |
        Where-Object { $_ -match '^\d+\.log$' })
    $controlFiles = @(Invoke-Kafka @('ls', '-1', "/var/lib/kafka/data/$control-0") |
        Where-Object { $_ -match '^\d+\.log$' })
    if ($timedFiles.Count -ne 2 -or $timedFiles -notcontains '00000000000000000001.log' -or $controlFiles.Count -ne 1) {
        throw "Expected time-based roll at offset 1 only in the timed topic. Timed: $timedFiles. Control: $controlFiles."
    }
    'Time-based roll: timed topic created a segment at offset 1; the identical control still had one segment'

    New-Topic $sizeRetention @('cleanup.policy=delete', 'segment.bytes=4096', 'retention.ms=-1', 'retention.bytes=-1', 'file.delete.delay.ms=1000')
    Write-Fixture $sizeRetention @(1..16 | ForEach-Object { "size-$_`t$payload" })
    if ((Get-StartOffset $sizeRetention) -ne 0) { throw 'Size retention baseline did not start at 0' }
    Invoke-Kafka @('/opt/kafka/bin/kafka-configs.sh', '--bootstrap-server', $bootstrap, '--entity-type', 'topics', '--entity-name', $sizeRetention, '--alter', '--add-config', 'retention.bytes=8192')
    $deadline = [DateTime]::UtcNow.AddSeconds(20)
    do {
        $sizeStart = Get-StartOffset $sizeRetention
        if ($sizeStart -gt 0) { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Size retention did not advance log start' }
        Start-Sleep -Milliseconds 500
    } while ($true)
    $tail = Invoke-Kafka @('/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', $bootstrap,
        '--topic', $sizeRetention, '--partition', '0', '--offset', '15', '--max-messages', '1',
        '--timeout-ms', '4000', '--property', 'print.key=true')
    if ($tail -notcontains "size-16`t$payload") { throw 'Size retention did not preserve the latest record' }
    "Size retention advanced start from 0 to $sizeStart with time retention disabled and the newest record readable"

    New-Topic $compact @('cleanup.policy=compact', 'segment.bytes=4096', 'min.cleanable.dirty.ratio=0.01', 'min.compaction.lag.ms=1500', 'delete.retention.ms=15000', 'file.delete.delay.ms=1000')
    $records = @("updated`told-$payload", "deleted`told-$payload", "updated`tlatest", "deleted`tNULL")
    $records += @(1..12 | ForEach-Object { "filler-$_`t$payload" })
    Write-Fixture $compact $records
    $deadline = [DateTime]::UtcNow.AddSeconds(40)
    do {
        $read = docker compose -p $project -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --topic $compact --partition 0 --offset earliest --timeout-ms 1600 --property print.key=true --property null.literal=NULL 2>$null
        $keyRecords = @($read | Where-Object { $_ -match '^(updated|deleted)\s' })
        if ($keyRecords.Count -eq 2 -and $keyRecords -contains "updated`tlatest" -and $keyRecords -contains "deleted`tNULL") { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Compaction did not converge for updated and deleted keys" }
        Start-Sleep -Milliseconds 500
    } while ($true)
    'Compaction retained the latest value and tombstone, removing both obsolete values'
    # Cleaning a new dirty segment gives the cleaner a chance to revisit expired tombstones.
    Start-Sleep -Seconds 16
    Write-Fixture $compact @(13..24 | ForEach-Object { "filler-$_`t$payload" })
    $deadline = [DateTime]::UtcNow.AddSeconds(40)
    do {
        $read = docker compose -p $project -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --topic $compact --partition 0 --offset earliest --timeout-ms 1600 --property print.key=true --property null.literal=NULL 2>$null
        $keyRecords = @($read | Where-Object { $_ -match '^(updated|deleted)\s' })
        if ($keyRecords.Count -eq 1 -and $keyRecords[0] -eq "updated`tlatest") { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Cleaner did not remove the expired tombstone' }
        Start-Sleep -Milliseconds 500
    } while ($true)
    'Compaction removed the expired tombstone and preserved the latest live value'
} finally {
    docker compose -p $project -f $compose down --volumes
    if ($LASTEXITCODE -ne 0) { throw 'Storage lab cleanup failed' }
}
