$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.ha.yaml'
docker compose -f $compose up -d --wait --wait-timeout 180
if ($LASTEXITCODE -ne 0) { throw 'HA cluster startup failed' }
docker compose -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker1:29092 --create --if-not-exists --topic lab.ha.replication --partitions 3 --replication-factor 3 --config min.insync.replicas=2
if ($LASTEXITCODE -ne 0) { throw 'HA topic creation failed' }
& "$PSScriptRoot/quorum.ps1"
