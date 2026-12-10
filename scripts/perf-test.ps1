param(
    [ValidateRange(1000, 100000)][int]$Records = 5000,
    [ValidateRange(100, 10000)][int]$Rate = 2000,
    [ValidateRange(128, 8192)][int]$RecordSize = 512
)
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$topic = "lab.perf.$([guid]::NewGuid())"
$bootstrap = 'localhost:29092'
docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server $bootstrap --create --topic $topic --partitions 3 --replication-factor 1 --config retention.ms=3600000
if ($LASTEXITCODE -ne 0) { throw 'Benchmark topic creation failed' }
$budget = [int][Math]::Ceiling($Records / $Rate) + 45

foreach ($batch in @(@{ Size = 16384; Linger = 0 }, @{ Size = 65536; Linger = 10 })) {
    foreach ($compression in @('none', 'lz4')) {
        "records=$Records size=$RecordSize rate=$Rate batch=$($batch.Size) linger=$($batch.Linger) compression=$compression acks=all"
        $result = docker compose -f $compose exec -T kafka timeout $budget /opt/kafka/bin/kafka-producer-perf-test.sh --topic $topic --num-records $Records --record-size $RecordSize --throughput $Rate --producer-props "bootstrap.servers=$bootstrap" acks=all "batch.size=$($batch.Size)" "linger.ms=$($batch.Linger)" "compression.type=$compression" 2>&1
        if ($LASTEXITCODE -ne 0) { throw ($result | Out-String) }
        $summary = $result | Where-Object { $_ -match "^$Records records sent,.*99th" } | Select-Object -Last 1
        if (-not $summary) { throw "Benchmark did not report $Records successful writes" }
        $summary
    }
}
