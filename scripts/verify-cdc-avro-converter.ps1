param([ValidateSet('Avro','JsonSchema','Protobuf')][string]$Format = 'Avro')
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$project = "avro-ddl-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$env:KAFKA_PORT='19106'
$env:MYSQL_PORT='13316'
$env:REGISTRY_PORT='18186'
$env:CONNECT_PORT='18086'
$topic = 'lab_avro.shop.avro_orders'
$registry = 'http://127.0.0.1:18186'
$connector = 'http://127.0.0.1:18086/connectors/lab_avro'
$old = [guid]::NewGuid()
$new = [guid]::NewGuid()

function Invoke-Lab([string[]]$Options) {
    $result = docker compose -p $project -f $compose @Options
    if ($LASTEXITCODE -ne 0) { throw "Compose command failed: $($Options[0])" }
    return $result
}

function Invoke-Sql([string]$Sql) {
    Invoke-Lab @('exec','-T','-e','MYSQL_PWD=commerce-lab','mysql','mysql','-ucommerce','shop','-e',$Sql)
}

$codec = @{
    Avro = @{ Converter = 'io.confluent.connect.avro.AvroConverter'; Consumer = 'kafka-avro-console-consumer'; Type = 'AVRO' }
    JsonSchema = @{ Converter = 'io.confluent.connect.json.JsonSchemaConverter'; Consumer = 'kafka-json-schema-console-consumer'; Type = 'JSON' }
    Protobuf = @{ Converter = 'io.confluent.connect.protobuf.ProtobufConverter'; Consumer = 'kafka-protobuf-console-consumer'; Type = 'PROTOBUF' }
}[$Format]

function Read-CdcMessages([int]$Count) {
    $lines = @(Invoke-Lab @('exec','-T','registry',$codec.Consumer,'--bootstrap-server','kafka:29092',
        '--topic',$topic,'--partition','0','--offset','earliest','--max-messages',"$Count",
        '--timeout-ms','25000','--property','schema.registry.url=http://registry:8081') | Where-Object { $_ -match '^\{.+\}$' })
    if ($lines.Count -ne $Count) { throw "Expected $Count decoded CDC records, got $($lines.Count)" }
    return $lines
}

try {
    Invoke-Lab @('up','-d','--build','--wait','--wait-timeout','180')
    Invoke-Sql "CREATE TABLE avro_orders (id CHAR(36) PRIMARY KEY); INSERT INTO avro_orders VALUES ('$old');"
    Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:29092',
        '--create','--topic',$topic,'--partitions','1','--replication-factor','1')
    $config = Get-Content -Raw (Join-Path $PSScriptRoot '../connectors/raw-cdc.json') | ConvertFrom-Json -AsHashtable
    $config['topic.prefix'] = 'lab_avro'
    $config['table.include.list'] = 'shop[.]avro_orders'
    $config['schema.history.internal.kafka.topic'] = 'lab_avro-history'
    $config['value.converter'] = $codec.Converter
    $config['value.converter.schema.registry.url'] = 'http://registry:8081'
    $config.Remove('value.converter.schemas.enable')
    Invoke-RestMethod -Method Put "$connector/config" -ContentType 'application/json' -Body ($config | ConvertTo-Json -Compress) -TimeoutSec 30 | Out-Null

    if ($Format -ne 'Avro') {
        # Verify the two encodings independently of the format's compatibility policy.
        Invoke-RestMethod -Method Put "$registry/config/$topic-value" -ContentType 'application/json' -Body '{"compatibility":"NONE"}' -TimeoutSec 10 | Out-Null
    }
    $snapshot = Read-CdcMessages 1
    if ($snapshot -notmatch [regex]::Escape("$old")) { throw 'CDC snapshot fixture missing' }
    Invoke-Sql "ALTER TABLE avro_orders ADD source VARCHAR(20) NOT NULL DEFAULT 'web'; INSERT INTO avro_orders VALUES ('$new','mobile');"
    $rows = @(Read-CdcMessages 2)
    if ($rows[0] -notmatch [regex]::Escape("$old") -or $rows[1] -notmatch [regex]::Escape("$new") -or $rows[1] -notmatch 'mobile') {
        throw 'Kafka consumer did not decode both CDC versions'
    }
    $v1 = Invoke-RestMethod "$registry/subjects/$topic-value/versions/1" -TimeoutSec 10
    $v2 = Invoke-RestMethod "$registry/subjects/$topic-value/versions/2" -TimeoutSec 10
    if ($Format -ne 'Avro') {
        if ($v1.id -eq $v2.id -or $v1.schemaType -ne $codec.Type -or $v2.schemaType -ne $codec.Type) {
            throw "Expected two distinct $($codec.Type) schemas"
        }
        "$Format converter registered IDs $($v1.id), $($v2.id) and decoded snapshot plus post-DDL event"
        return
    }
    if ($v1.id -eq $v2.id -or $v1.schema -match '"name"\s*:\s*"source".{0,100}"default"\s*:\s*"web"' -or
        $v2.schema -notmatch '"name"\s*:\s*"source".{0,100}"default"\s*:\s*"web"') {
        throw 'Registry did not record the expected field evolution'
    }
    Invoke-RestMethod -Method Put "$registry/config/$topic-value" -ContentType 'application/json' -Body '{"compatibility":"BACKWARD"}' -TimeoutSec 10 | Out-Null
    Invoke-RestMethod -Method Put "$connector/stop" -TimeoutSec 15 | Out-Null
    $deadline = [datetime]::UtcNow.AddSeconds(40)
    do {
        $state = Invoke-RestMethod "$connector/status" -TimeoutSec 5
        if ($state.connector.state -eq 'STOPPED' -and -not $state.tasks.Count) { break }
        if ([datetime]::UtcNow -ge $deadline) { throw 'Could not stop the connector to flush its source checkpoint' }
        Start-Sleep -Milliseconds 500
    } while ($true)
    $checkpoint = (Invoke-RestMethod "$connector/offsets" -TimeoutSec 5).offsets
    if (-not $checkpoint.Count) { throw 'No persisted source checkpoint before incompatible DDL' }
    Invoke-RestMethod -Method Put "$connector/resume" -TimeoutSec 15 | Out-Null
    $incompatible = [guid]::NewGuid()
    Invoke-Sql "ALTER TABLE avro_orders RENAME COLUMN id TO order_id; INSERT INTO avro_orders (order_id,source) VALUES ('$incompatible','mobile');"
    $deadline = [datetime]::UtcNow.AddSeconds(40)
    do {
        $status = Invoke-RestMethod "$connector/status" -TimeoutSec 5
        $failed = $status.tasks | Where-Object state -eq 'FAILED'
        if ($failed) { break }
        if ([datetime]::UtcNow -ge $deadline) { throw 'Expected the incompatible CDC record to fail the connector task' }
        Start-Sleep -Milliseconds 500
    } while ($true)
    if ($failed.trace -notmatch '409' -or $failed.trace -notmatch 'order_id') {
        throw "Unexpected failure for incompatible DDL: $($failed.trace)"
    }
    $since = [datetime]::UtcNow.ToString('o')
    Invoke-RestMethod -Method Post "$connector/tasks/0/restart" -ContentType 'application/json' -TimeoutSec 15 | Out-Null
    $deadline = [datetime]::UtcNow.AddSeconds(40)
    do {
        $recent = Invoke-Lab @('logs','--since',$since,'connect')
        $trace = $recent -join " "
        if ($trace -match '409' -and $trace -match 'order_id') {
            'Task restart reproduced the incompatible schema rejection'
            break
        }
        if ($trace -match 'ParsingException.*Trying to change column id.*does not exist.*RENAME COLUMN id TO order_id') {
            'Task restart failed while reapplying the rename against recovered schema history'
            break
        }
        if ([datetime]::UtcNow -ge $deadline) { throw 'Restart did not demonstrate a fresh failure tied to the incompatible DDL' }
        Start-Sleep -Milliseconds 750
    } while ($true)
    $versions = @(Invoke-RestMethod "$registry/subjects/$topic-value/versions" -TimeoutSec 10)
    $end = Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','kafka:29092','--topic',$topic,'--time','latest')
    if (@($versions | ForEach-Object { $_ }).Count -ne 2 -or $end -notcontains "${topic}:0:2") {
        throw "Incompatible DDL changed registry versions or Kafka log end: $versions / $end"
    }
    'Registry rejected incompatible live DDL with HTTP 409; two prior versions and records remain'
    "Connect AvroConverter registered schema IDs $($v1.id), $($v2.id); Avro consumer decoded snapshot and post-DDL insert"
} catch {
    docker compose -p $project -f $compose logs --tail 60 mysql connect registry
    throw
} finally {
    Invoke-Lab @('down','--volumes')
}
