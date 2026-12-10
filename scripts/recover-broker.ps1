param([Parameter(Mandatory)][ValidateSet('broker1','broker2','broker3')][string]$Broker)
$ErrorActionPreference = 'Stop'
docker compose -f (Join-Path $PSScriptRoot '../infra/compose.ha.yaml') up -d --wait --wait-timeout 90 $Broker
if ($LASTEXITCODE -ne 0) { throw 'Unable to recover lab broker' }
