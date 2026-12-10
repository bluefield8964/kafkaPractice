param(
    [Parameter(Mandatory)][ValidateRange(0,2)][int]$Partition,
    [Parameter(Mandatory)][ValidateRange(0,[long]::MaxValue)][long]$Offset,
    [switch]$ConfirmLab
)
$ErrorActionPreference = 'Stop'
if (-not $ConfirmLab) { throw 'Supply -ConfirmLab to replay this lab record.' }
$port = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$port/lab/reliability/replay/$Partition/$Offset" -TimeoutSec 25
