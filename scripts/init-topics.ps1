$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
foreach ($topic in @('commerce.orders.events', 'commerce.payments.events', 'commerce.inventory.events', 'commerce.analytics.order-deliveries', 'mysql.shop.orders', 'lab.partitions', 'lab.transactions', 'lab.reliability.input', 'lab.reliability.dlt', 'lab.dossier.ordered', 'lab.dossier.payment-unknown')) {
    docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Unable to create $topic" }
}
