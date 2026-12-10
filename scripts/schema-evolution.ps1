param([ValidateSet('AVRO','JSON','PROTOBUF')][string]$Format = 'AVRO')
$ErrorActionPreference = 'Stop'
$port = if ($env:REGISTRY_PORT) { $env:REGISTRY_PORT } else { 18081 }
$base = "http://127.0.0.1:$port"
$subject = "lab.$($Format.ToLowerInvariant()).evolution.$([guid]::NewGuid())-value"
$contentType = 'application/vnd.schemaregistry.v1+json'
$versions = "$base/subjects/$subject/versions"
$schemaV1 = '{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}'
$schemaV2 = '{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"source","type":"string","default":"web"}]}'
$schemaBad = '{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"source","type":"string"},{"name":"region","type":"string"}]}'
switch ($Format) {
    'JSON' {
        $schemaV1 = '{"type":"object","additionalProperties":false,"properties":{"id":{"type":"string"}},"required":["id"]}'
        $schemaV2 = '{"type":"object","additionalProperties":false,"properties":{"id":{"type":"string"},"source":{"type":"string"}},"required":["id"]}'
        $schemaBad = '{"type":"object","additionalProperties":false,"properties":{"id":{"type":"integer"},"source":{"type":"string"}},"required":["id"]}'
    }
    'PROTOBUF' {
        $schemaV1 = 'syntax = "proto3"; message Order { string id = 1; }'
        $schemaV2 = 'syntax = "proto3"; message Order { string id = 1; string source = 2; }'
        $schemaBad = 'syntax = "proto3"; message Order { int32 id = 1; string source = 2; }'
    }
}
Invoke-RestMethod -Method Put -Uri "$base/config/$subject" -ContentType $contentType -Body '{"compatibility":"BACKWARD"}' -TimeoutSec 10 | Out-Null
foreach ($schema in @($schemaV1, $schemaV2)) {
    $body = @{schema = $schema; schemaType = $Format} | ConvertTo-Json -Compress
    $result = Invoke-RestMethod -Method Post -Uri $versions -ContentType $contentType -Body $body -TimeoutSec 10
    if (-not $result.id) { throw 'Registry did not return a schema ID' }
    Write-Output "Registered schema ID $($result.id)"
}
$body = @{schema = $schemaBad; schemaType = $Format} | ConvertTo-Json -Compress
$response = Invoke-WebRequest -Method Post -Uri $versions -ContentType $contentType -Body $body -TimeoutSec 10 -SkipHttpErrorCheck
if ($response.StatusCode -ne 409) { throw "Expected HTTP 409, got $($response.StatusCode)" }
Write-Output "$subject rejected incompatible schema (HTTP 409)"

$registered = Invoke-RestMethod -Uri $versions -TimeoutSec 10
if (($registered -join ',') -ne '1,2') { throw "Expected only the two accepted versions, got $registered" }