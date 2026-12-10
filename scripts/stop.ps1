$ErrorActionPreference = 'Stop'
docker compose -f (Join-Path $PSScriptRoot '../infra/compose.yaml') down
if ($LASTEXITCODE -ne 0) { throw 'Compose shutdown failed' }
