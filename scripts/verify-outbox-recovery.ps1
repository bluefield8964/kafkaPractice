param([guid[]]$EventId)
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$port = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
if (-not $EventId) {
    $EventId = @(1..2 | ForEach-Object {
        $order = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$port/orders" -ContentType 'application/json' -Body '{"amount":17.25,"currency":"TWD"}' -TimeoutSec 15
        [guid]$order.eventId
    })
}
if ($EventId.Count -gt 50 -or @($EventId | Select-Object -Unique).Count -ne $EventId.Count) {
    throw 'Supply at most 50 unique order event IDs'
}

$expected = @{}
$messages = foreach ($id in $EventId) {
    $sql = "SELECT CONCAT(aggregateid, CHAR(9), payload) FROM outbox WHERE id='$id' AND aggregatetype='orders'"
    $row = docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce -N -r shop -e $sql
    if ($LASTEXITCODE -ne 0 -or @($row).Count -ne 1) { throw "Expected one original Outbox row for $id" }
    $key, $body = $row -split "`t", 2
    $event = ConvertFrom-Json -InputObject $body
    if (([guid]$key) -ne ([guid]$event.orderId) -or ([guid]$event.eventId) -ne $id) {
        throw "Outbox metadata does not match $id"
    }
    $expected[$id] = $row
    $row
}

$topic = "lab.dossier.recovery.$([guid]::NewGuid())"
$broker = 'kafka:29092'
docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server $broker --create --topic $topic --partitions 1 --replication-factor 1 --config retention.ms=3600000
if ($LASTEXITCODE -ne 0) { throw 'Recovery topic creation failed' }
$messages | docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $broker --topic $topic --property parse.key=true --producer-property acks=all
if ($LASTEXITCODE -ne 0) { throw 'Outbox replay publication failed' }
$records = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $broker --topic $topic --from-beginning --max-messages $EventId.Count --timeout-ms 10000 --property print.key=true
if ($LASTEXITCODE -ne 0 -or @($records).Count -ne $EventId.Count) { throw 'Recovery read failed' }
foreach ($record in $records) {
    $key, $body = $record -split "`t", 2
    $id = [guid](ConvertFrom-Json -InputObject $body).eventId
    if (-not $expected.ContainsKey($id) -or $record -cne $expected[$id]) {
        throw "Unexpected or duplicate record for $id"
    }
    $expected.Remove($id)
}
"Outbox replay verified for $($EventId.Count) events in $topic"
