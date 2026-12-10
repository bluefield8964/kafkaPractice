param([switch]$RestartLab, [switch]$ExpandLab)
$ErrorActionPreference = 'Stop'
$root = Join-Path $PSScriptRoot '..'
$compose = Join-Path $root 'infra/compose.yaml'
$key = [guid]::NewGuid().ToString()
$topic = 'lab.dossier.ordered'
$group = 'lab-dossier-ordered'
$worker = $null
$runtimeJar = $null

function Send-Versions([long[]]$Versions) {
    $Versions | ForEach-Object { "$key`t$_" } | docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic $topic --property parse.key=true --producer-property acks=all
    if ($LASTEXITCODE -ne 0) { throw 'Version publication failed' }
}

function Wait-ForState([string]$Expected) {
    $deadline = [DateTime]::UtcNow.AddSeconds(75)
    do {
        if ($worker -and $worker.HasExited) { throw "Ordered worker exited with code $($worker.ExitCode)" }
        $sql = "SELECT CONCAT(s.applied_version, ':', GROUP_CONCAT(CONCAT(e.event_version, '=', e.applied) ORDER BY e.event_version)) FROM lab_ordered_state s JOIN lab_ordered_event e USING (aggregate_id) WHERE s.aggregate_id = '$key' GROUP BY s.applied_version"
        $actual = docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce -N shop -e $sql
        if ($LASTEXITCODE -ne 0) { throw 'Ordered lab state query failed' }
        if ($actual -eq $Expected) { return }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Expected $Expected, got $actual for $key" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

function Start-Worker {
    Start-Process -FilePath java -ArgumentList @('-jar', ('"' + $runtimeJar + '"'), '--server.port=0', '--spring.kafka.listener.auto-startup=false', '--lab.ordered.auto-startup=true', "--lab.ordered.topic=$topic", "--lab.ordered.group=$group", '--lab.ordered.metadata-max-age-ms=1000') -WindowStyle Hidden -PassThru
}

function Get-NonemptyPartitions {
    $offsets = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic $topic --time latest
    if ($LASTEXITCODE -ne 0) { throw 'Could not read partition offsets' }
    foreach ($row in $offsets) {
        if ($row -match ':(\d+):([1-9]\d*)$') { [int]$Matches[1] }
    }
}

if ($ExpandLab) {
    Push-Location $root
    try {
        $chosen = mvn -q -pl producer-consumer-labs compile exec:java '-Dexec.args=moving-order-key'
        if ($LASTEXITCODE -ne 0) { throw 'Could not select a moving UUID' }
        $key = ([guid]($chosen | Select-Object -Last 1)).ToString()
    } finally { Pop-Location }
    $topic = "lab.dossier.ordered.$key"
    $group = $topic
    docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic $topic --partitions 8 --replication-factor 1 --config retention.ms=3600000
    if ($LASTEXITCODE -ne 0) { throw 'Expansion fixture topic creation failed' }
}

try {
    if ($RestartLab -or $ExpandLab) {
        $runtimeJar = Join-Path ([IO.Path]::GetTempPath()) "kafka-ordered-$key.jar"
        Copy-Item -LiteralPath (Join-Path $root 'order-service/target/order-service-1.0.0-SNAPSHOT.jar') -Destination $runtimeJar
        $worker = Start-Worker
    }
    if ($ExpandLab) {
        Send-Versions @(1)
        Wait-ForState '1:1=1'
        $before = @(Get-NonemptyPartitions)
        if ($before.Count -ne 1) { throw 'Expected one partition with version 1' }
        docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --alter --topic $topic --partitions 16
        if ($LASTEXITCODE -ne 0) { throw 'Topic expansion failed' }
        Send-Versions @(3)
        Wait-ForState '1:1=1,3=0'
        $after = @(Get-NonemptyPartitions)
        if ($after.Count -ne 2 -or $after -notcontains $before[0]) { throw 'Version 3 did not move to a new partition' }
        "8 to 16 partitions: version 1 stayed in $($before[0]); version 3 moved to $($after | Where-Object { $_ -ne $before[0] })"
    } else {
        Send-Versions @(1, 3)
    }
    Wait-ForState '1:1=1,3=0'
    Write-Output 'Version 3 is pending while version 2 is missing'
    if ($RestartLab) {
        Stop-Process -Id $worker.Id
        $worker.WaitForExit()
        $worker = $null
        Wait-ForState '1:1=1,3=0'
        $worker = Start-Worker
    }
    Send-Versions @(2, 3)
    Wait-ForState '3:1=1,2=1,3=1'
    Write-Output 'Versions 1, 2 and 3 are applied exactly once in the database ledger'
} finally {
    if ($null -ne $worker -and -not $worker.HasExited) {
        Stop-Process -Id $worker.Id
        $worker.WaitForExit()
    }
    if ($runtimeJar) { Remove-Item -LiteralPath $runtimeJar -ErrorAction SilentlyContinue }
}
