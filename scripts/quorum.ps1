param([ValidateSet('broker1','broker2','broker3')][string]$Broker = 'broker1')
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.ha.yaml'
docker compose -f $compose exec -T $Broker /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server "${Broker}:29092" describe --status
if ($LASTEXITCODE -ne 0) { throw 'Quorum query failed' }
docker compose -f $compose exec -T $Broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${Broker}:29092" --describe --topic lab.ha.replication
if ($LASTEXITCODE -ne 0) { throw 'Topic query failed' }
