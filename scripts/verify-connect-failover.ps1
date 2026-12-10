param([switch]$ConfirmLab)
$ErrorActionPreference = 'Stop'
if (-not $ConfirmLab) { throw 'Supply -ConfirmLab to stop the assigned Connect worker in the development lab' }
$compose = @('-f', (Join-Path $PSScriptRoot '../infra/compose.yaml'), '-f', (Join-Path $PSScriptRoot '../infra/compose.connect-ha.yaml'))
$connectPort = if ($env:CONNECT_PORT) { $env:CONNECT_PORT } else { 18083 }
$peerPort = if ($env:CONNECT_PEER_PORT) { $env:CONNECT_PEER_PORT } else { 18084 }
$orderPort = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
$urls = @{ connect = "http://127.0.0.1:$connectPort"; 'connect-peer' = "http://127.0.0.1:$peerPort" }

function Wait-ForOwner([string]$Api, [string]$Expected) {
    $deadline = [DateTime]::UtcNow.AddSeconds(55)
    do {
        try {
            $state = Invoke-RestMethod "$Api/connectors/raw-cdc/status" -TimeoutSec 3
            $task = @($state.tasks) | Select-Object -First 1
            if ($task.state -eq 'RUNNING' -and $task.worker_id -match '^(connect(?:-peer)?):8083$') {
                $owner = $Matches[1]
                if (-not $Expected -or $owner -eq $Expected) { return $owner }
            }
        } catch {
            if ([DateTime]::UtcNow -ge $deadline) { throw }
        }
        if ([DateTime]::UtcNow -ge $deadline) { throw "No running raw-cdc task on expected worker '$Expected'" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

function Wait-ForProjection([guid]$Id) {
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    do {
        $sql = "SELECT COUNT(*) FROM order_projection WHERE id='$Id' AND amount=31.25 AND version=1"
        $count = docker compose @compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce -N shop -e $sql
        if ($LASTEXITCODE -ne 0) { throw 'Projection query failed' }
        if ($count -eq '1') { return }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Projection did not catch up for $Id" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

docker compose @compose up -d --wait --wait-timeout 120 connect connect-peer
if ($LASTEXITCODE -ne 0) { throw 'Connect peer did not start' }
$owner = Wait-ForOwner $urls.connect ''
$survivor = if ($owner -eq 'connect') { 'connect-peer' } else { 'connect' }
$agent = $urls[$survivor]
$before = (Invoke-RestMethod "$agent/connectors/raw-cdc/offsets" -TimeoutSec 5).offsets | Select-Object -First 1
if (-not $before.offset.file -or $null -eq $before.offset.pos) { throw 'Existing source offset is missing' }

try {
    docker compose @compose kill -s SIGKILL $owner
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop the assigned worker' }
    $order = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$orderPort/orders" -ContentType 'application/json' -Body '{"amount":31.25,"currency":"TWD"}' -TimeoutSec 10
    $id = [guid]$order.orderId
    $null = Wait-ForOwner $agent $survivor
    Wait-ForProjection $id

    $records = docker compose @compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic mysql.shop.orders --from-beginning --timeout-ms 8000 2>$null
    $insert = $records | Where-Object { $_ -like "*$id*" } | ForEach-Object { $_ | ConvertFrom-Json } |
        Where-Object { $_.op -eq 'c' -and $_.after.id -eq "$id" } | Select-Object -First 1
    if (-not $insert) { throw 'No binlog insert event found for the order created after worker stop' }

    $deadline = [DateTime]::UtcNow.AddSeconds(85)
    do {
        $after = (Invoke-RestMethod "$agent/connectors/raw-cdc/offsets" -TimeoutSec 5).offsets | Select-Object -First 1
        # Debezium's resume position can point to the start of the event sequence.
        # Compare persisted offsets with each other, not with the emitted record's source.pos.
        if ($after.offset.file -gt $before.offset.file -or
            ($after.offset.file -eq $before.offset.file -and [long]$after.offset.pos -gt [long]$before.offset.pos)) { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Source offset did not advance after failover' }
        Start-Sleep -Seconds 2
    } while ($true)
    "raw-cdc moved from $owner to $survivor; recovered binlog insert into MySQL projection"
    "Source offset advanced $($before.offset.file):$($before.offset.pos) -> $($after.offset.file):$($after.offset.pos)"
} finally {
    docker compose @compose up -d --wait --wait-timeout 120 $owner
    if ($LASTEXITCODE -ne 0) { throw "Could not restore $owner" }
}
