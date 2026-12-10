$ErrorActionPreference = 'Stop'
$port = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
$uri = "http://127.0.0.1:$port/orders"
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$order = Invoke-RestMethod -Method Post -Uri $uri -ContentType 'application/json' -Body '{"amount":12.34,"currency":"TWD"}' -TimeoutSec 15
if (-not $order.eventId -or -not $order.orderId) { throw 'No event ID or order ID returned' }
foreach ($topic in @('commerce.orders.events', 'mysql.shop.orders')) {
    $records = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic $topic --from-beginning --timeout-ms 10000 --property print.key=true 2>$null
    if (-not ($records | Select-String -SimpleMatch $order.orderId)) { throw "Order $($order.orderId) missing from $topic" }
    Write-Output "$topic contains order $($order.orderId)"
}
