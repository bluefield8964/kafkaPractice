$ErrorActionPreference = 'Stop'
$root = Join-Path $PSScriptRoot '..'
$compose = Join-Path $root 'infra/compose.yaml'
$token = [guid]::NewGuid().ToString('N')
$table = "lab_schema_$token"
$name = "lab-ddl-$token"
$topic = "$name.shop.$table"
$avroTopic = "$name-avro"
$port = if ($env:CONNECT_PORT) { $env:CONNECT_PORT } else { 18083 }
$uri = "http://127.0.0.1:$port/connectors/$name"
$oldId = [guid]::NewGuid().ToString()
$newId = [guid]::NewGuid().ToString()
$file = $null
$registered = $false

function Invoke-LabSql([string]$Sql) {
    docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce shop -e $Sql
    if ($LASTEXITCODE -ne 0) { throw 'DDL fixture SQL failed' }
}

function Read-Cdc([int]$Count) {
    $messages = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic $topic --partition 0 --offset earliest --max-messages $Count --timeout-ms 30000
    if ($LASTEXITCODE -ne 0 -or @($messages).Count -ne $Count) { throw "Expected $Count CDC messages" }
    return $messages
}

Invoke-LabSql "CREATE TABLE $table (id CHAR(36) PRIMARY KEY); INSERT INTO $table VALUES ('$oldId');"
try {
    docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic $topic --partitions 1 --replication-factor 1 --config retention.ms=3600000
    if ($LASTEXITCODE -ne 0) { throw 'DDL topic creation failed' }
    docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic $avroTopic --partitions 1 --replication-factor 1 --config retention.ms=3600000
    if ($LASTEXITCODE -ne 0) { throw 'Avro topic creation failed' }
    $config = Get-Content -Raw (Join-Path $root 'connectors/raw-cdc.json') | ConvertFrom-Json -AsHashtable
    $config['table.include.list'] = "shop[.]$table"
    $config['database.server.id'] = (Get-Random -Minimum 6000000 -Maximum 9000000).ToString()
    $config['topic.prefix'] = $name
    $config['schema.history.internal.kafka.topic'] = "$name-history"
    Invoke-RestMethod -Method Put -Uri "$uri/config" -ContentType 'application/json' -Body ($config | ConvertTo-Json -Compress) -TimeoutSec 20 | Out-Null
    $registered = $true

    $old = Read-Cdc 1 | ConvertFrom-Json
    if ($old.op -ne 'r' -or $old.after.id -ne $oldId) { throw 'V1 snapshot fixture missing' }
    Invoke-LabSql "ALTER TABLE $table ADD source VARCHAR(20) NOT NULL DEFAULT 'web'; INSERT INTO $table (id, source) VALUES ('$newId', 'mobile');"
    $records = @(Read-Cdc 2)
    $new = $records[1] | ConvertFrom-Json
    if ($new.op -ne 'c' -or $new.after.id -ne $newId -or $new.after.source -ne 'mobile') { throw 'V2 streaming fixture missing' }

    $file = New-TemporaryFile
    $records | Set-Content -LiteralPath $file.FullName -Encoding utf8
    Push-Location $root
    try {
        mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=schema-ddl `"$($file.FullName)`" $avroTopic"
        if ($LASTEXITCODE -ne 0) { throw 'Avro schema resolution failed' }
    } finally {
        Pop-Location
    }
} finally {
    try {
        if ($registered) { Invoke-RestMethod -Method Delete -Uri $uri -TimeoutSec 15 | Out-Null }
    } finally {
        if ($file) { Remove-Item -LiteralPath $file.FullName -ErrorAction SilentlyContinue }
        Invoke-LabSql "DROP TABLE IF EXISTS $table"
    }
}
