$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$topics = @(
    'commerce.orders.events',
    'commerce.payments.events',
    'commerce.inventory.events',
    'commerce.analytics.order-deliveries',
    'mysql.shop.orders'
)
$expected = @{
    'cleanup.policy' = 'delete'
    'retention.ms' = '604800000'
    'retention.bytes' = '-1'
    'max.message.bytes' = '1048588'
    'min.insync.replicas' = '1'
}
foreach ($topic in $topics) {
    $description = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic $topic
    if ($LASTEXITCODE -ne 0 -or -not ($description -match 'PartitionCount:\s+3\s+ReplicationFactor:\s+1\b')) {
        throw "Expected three partitions and RF1 for $topic"
    }
    $configs = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:29092 --entity-type topics --entity-name $topic --describe --all
    if ($LASTEXITCODE -ne 0) { throw "Unable to read effective settings for $topic" }
    foreach ($key in $expected.Keys) {
        $pattern = '^\s*' + [regex]::Escape($key) + '=' + [regex]::Escape($expected[$key]) + '\s'
        if (-not ($configs -match $pattern)) { throw "Unexpected setting for ${topic}: $key (expected $($expected[$key]))" }
    }
    "$topic matches the default lab catalog"
}
