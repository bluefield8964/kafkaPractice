param(
    [Parameter(Mandatory)][ValidateSet('broker1','broker2','broker3')][string]$Broker,
    [switch]$ConfirmLab
)
$ErrorActionPreference = 'Stop'
if (-not $ConfirmLab) { throw 'Supply -ConfirmLab to stop this lab broker.' }
docker compose -f (Join-Path $PSScriptRoot '../infra/compose.ha.yaml') stop --timeout 15 $Broker
if ($LASTEXITCODE -ne 0) { throw 'Unable to stop lab broker' }
