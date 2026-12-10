$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.source-eos.yaml'
$project = "cdc-binlog-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$port = if ($env:SOURCE_EOS_PORT) { $env:SOURCE_EOS_PORT } else { 18085 }
$base = "http://127.0.0.1:$port/connectors"
$old = 'binlog-old'
$rebuilt = 'binlog-rebuilt'
$before = [guid]::NewGuid()
$deleted = [guid]::NewGuid()
$missingInsert = [guid]::NewGuid()
$liveInsert = [guid]::NewGuid()
$configPath = Join-Path $PSScriptRoot '../connectors/raw-cdc.json'
$previousMode = $env:SOURCE_EOS_SUPPORT
$env:SOURCE_EOS_SUPPORT = 'enabled'

function Invoke-Lab([string[]]$Arguments) {
    $result = docker compose -p $project -f $compose @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Compose lab command failed: $($Arguments[0])" }
    return $result
}

function Invoke-MySql([string]$Sql) {
    Invoke-Lab @('exec','-T','-e','MYSQL_PWD=root-lab','mysql','mysql','-uroot','--batch',
        '--skip-column-names','shop','-e',$Sql)
}

function Set-Connector([string]$Name, [int]$ServerId) {
    $config = Get-Content -Raw $configPath | ConvertFrom-Json -AsHashtable
    $config['topic.prefix'] = $Name
    $config['database.server.id'] = "$ServerId"
    $config['schema.history.internal.kafka.topic'] = "$Name-history"
    $config['exactly.once.support'] = 'required'
    Invoke-RestMethod -Method Put -Uri "$base/$Name/config" -ContentType 'application/json' -Body ($config | ConvertTo-Json -Compress) -TimeoutSec 20 | Out-Null
}

function Wait-Task([string]$Name, [string]$Expected) {
    $deadline = [datetime]::UtcNow.AddSeconds(60)
    do {
        $status = Invoke-RestMethod "$base/$Name/status" -TimeoutSec 5 -SkipHttpErrorCheck -StatusCodeVariable code
        if ($code -ne 200 -and $code -ne 404) { throw "Unexpected connector status HTTP ${code}: $status" }
        if ($Expected -eq 'STOPPED' -and $status.connector.state -eq 'STOPPED' -and -not $status.tasks.Count) { return $status }
        $task = $status.tasks | Select-Object -First 1
        if ($task.state -eq $Expected) { return $task }
        if ($task.state -eq 'FAILED') { throw $task.trace }
        if ([datetime]::UtcNow -ge $deadline) { throw "Connector $Name did not reach $Expected" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

function Read-Records([string]$Name, [int]$Count) {
    $result = Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server','kafka:29092','--topic',"$Name.shop.orders",'--partition','0','--offset','earliest',
        '--isolation-level','read_committed','--max-messages',"$Count",'--timeout-ms','25000')
    $records = @($result | ForEach-Object { $_ | ConvertFrom-Json })
    if ($records.Count -ne $Count) { throw "Expected $Count committed records for $Name, got $($records.Count)" }
    return $records
}

function Save-Projection([string]$Generation, [object[]]$Records) {
    if ($Generation -notin @('old','rebuilt')) { throw "Invalid projection generation: $Generation" }
    $rows = foreach ($record in $Records) {
        $row = $record.after
        $id = [guid]$row.id
        $amount = ([decimal]$row.amount).ToString('0.00', [cultureinfo]::InvariantCulture)
        $currency = $row.currency
        $version = [long]$row.version
        if ($record.op -notin @('r','c') -or $currency -cnotmatch '^[A-Z]{3}$') {
            throw 'Expected a snapshot or insert event in this fixture'
        }
        "('$Generation','$id',$amount,'$currency',$version)"
    }
    Invoke-MySql ("INSERT INTO projection_lab.order_rows (generation,id,amount,currency,version) VALUES " + ($rows -join ','))
}

function Assert-Projection([string[]]$Expected, [string[]]$Actual, [string]$Message) {
    if (($Expected -join "`n") -cne ($Actual -join "`n")) { throw "$Message : $Actual / $Expected" }
}

try {
    Invoke-Lab @('up','-d','--wait','--wait-timeout','150')
    foreach ($name in @($old,$rebuilt)) {
        Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:29092',
            '--create','--topic',"$name.shop.orders",'--partitions','1','--replication-factor','1')
    }
    Invoke-MySql @"
CREATE DATABASE projection_lab;
CREATE TABLE projection_lab.order_rows (
    generation VARCHAR(20) NOT NULL,
    id CHAR(36) NOT NULL,
    amount DECIMAL(12,2) NOT NULL,
    currency CHAR(3) NOT NULL,
    version BIGINT NOT NULL,
    PRIMARY KEY (generation,id)
);
CREATE TABLE projection_lab.routing (
    slot TINYINT PRIMARY KEY,
    active_generation VARCHAR(20) NOT NULL
);
INSERT INTO projection_lab.routing VALUES (1,'old');
CREATE VIEW projection_lab.active_orders AS
SELECT p.id,p.amount,p.currency,p.version
FROM projection_lab.order_rows p JOIN projection_lab.routing r
    ON r.slot=1 AND r.active_generation=p.generation;
"@
    $activeQuery = 'SELECT id,amount,currency,version FROM projection_lab.active_orders ORDER BY id'
    $sourceQuery = 'SELECT id,amount,currency,version FROM shop.orders ORDER BY id'
    Invoke-MySql "INSERT INTO orders(id,amount,currency,version) VALUES ('$before',10.00,'TWD',1), ('$deleted',20.00,'TWD',1)"
    Set-Connector $old 6001
    Wait-Task $old 'RUNNING' | Out-Null
    $original = @(Read-Records $old 2)
    if (@($original | Where-Object { $_.op -eq 'r' }).Count -ne 2 -or
        (($original.after.id | Sort-Object) -join ',') -ne ((@("$before","$deleted") | Sort-Object) -join ',')) {
        throw 'Unexpected original snapshot'
    }

    Save-Projection 'old' $original
    $oldRows = @(Invoke-MySql $activeQuery)
    Assert-Projection @(Invoke-MySql $sourceQuery) $oldRows 'Old projection did not match initial source'

    Invoke-RestMethod -Method Put "$base/$old/stop" -TimeoutSec 15 | Out-Null
    Wait-Task $old 'STOPPED' | Out-Null
    $checkpoint = (Invoke-RestMethod "$base/$old/offsets" -TimeoutSec 5).offsets | Select-Object -First 1
    $oldFile = $checkpoint.offset.file
    if ($oldFile -notmatch '^mysql-bin\.\d+$') { throw "Unexpected Source Offset file: $oldFile" }

    Invoke-MySql "UPDATE orders SET amount=15.00, version=2 WHERE id='$before'; DELETE FROM orders WHERE id='$deleted'; INSERT INTO orders VALUES ('$missingInsert',30.00,'TWD',1,DEFAULT); FLUSH BINARY LOGS;"
    $logs = @(Invoke-MySql 'SHOW BINARY LOGS')
    $latest = ($logs[-1] -split "`t")[0]
    if ($latest -notmatch '^mysql-bin\.\d+$' -or $latest -eq $oldFile) { throw 'MySQL did not rotate the binary log' }
    Invoke-MySql "PURGE BINARY LOGS TO '$latest'"
    if (@(Invoke-MySql 'SHOW BINARY LOGS' | Where-Object { ($_ -split "`t")[0] -eq $oldFile }).Count) {
        throw 'The checkpoint binlog still exists'
    }

    Invoke-RestMethod -Method Put "$base/$old/resume" -TimeoutSec 15 | Out-Null
    $failed = Wait-Task $old 'FAILED'
    if ($failed.trace -notmatch '(?is)(binlog|bin log).*(not available|no longer|purged|missing)') {
        throw "Old connector failed for an unexpected reason: $($failed.trace)"
    }
    "Old Source Offset ${oldFile}:$($checkpoint.offset.pos) rejected after purge to $latest"

    Set-Connector $rebuilt 6002
    Wait-Task $rebuilt 'RUNNING' | Out-Null
    $snapshot = @(Read-Records $rebuilt 2)
    $projection = @{}
    foreach ($record in $snapshot) {
        if ($record.op -ne 'r' -or $projection.ContainsKey($record.after.id)) { throw 'Expected one snapshot row per key' }
        $projection[$record.after.id] = $record.after
    }
    if ($projection.Count -ne 2 -or $projection.ContainsKey("$deleted") -or
        $projection["$before"].version -ne 2 -or $projection["$missingInsert"].version -ne 1) {
        throw 'Fresh snapshot did not reflect the update, delete and insert lost from the binlog'
    }

    Invoke-MySql "INSERT INTO orders(id,amount,currency,version) VALUES ('$liveInsert',40.00,'USD',1)"
    $stream = @(Read-Records $rebuilt 3)
    if ($stream[2].op -ne 'c' -or $stream[2].after.id -ne "$liveInsert") {
        throw 'New connector did not resume live binlog streaming'
    }
    # Change only the routing row, and only if the comparison still holds in this statement.
    $cutoverSql = @"
UPDATE projection_lab.routing
SET active_generation='rebuilt'
WHERE slot=1 AND active_generation='old'
  AND (SELECT COUNT(*) FROM projection_lab.order_rows WHERE generation='rebuilt')
      = (SELECT COUNT(*) FROM shop.orders)
  AND NOT EXISTS (
      SELECT 1 FROM shop.orders s
      LEFT JOIN projection_lab.order_rows p ON p.generation='rebuilt' AND p.id=s.id
      WHERE p.id IS NULL OR p.amount<>s.amount OR p.currency<>s.currency OR p.version<>s.version
  );
SELECT ROW_COUNT();
"@

    Save-Projection 'rebuilt' $snapshot
    if ((Invoke-MySql $cutoverSql) -ne '0') { throw 'Cutover accepted an incomplete shadow projection' }
    Assert-Projection $oldRows @(Invoke-MySql $activeQuery) 'Blocked cutover changed the active generation'
    'Cutover guard rejected the shadow projection while a live record was missing'
    Save-Projection 'rebuilt' @($stream[2])
    $source = @(Invoke-MySql $sourceQuery)
    if ($source.Count -ne 3) { throw 'Unexpected source row count before cutover' }
    $rebuiltRows = @(Invoke-MySql "SELECT id,amount,currency,version FROM projection_lab.order_rows WHERE generation='rebuilt' ORDER BY id")
    Assert-Projection $source $rebuiltRows 'Durable rebuilt projection did not reconcile'
    Assert-Projection $oldRows @(Invoke-MySql $activeQuery) 'Active reader leaked rebuilt data before cutover'

    $switched = Invoke-MySql $cutoverSql
    if ($switched -ne '1') { throw 'Projection cutover did not change exactly one routing row' }
    Assert-Projection $source @(Invoke-MySql $activeQuery) 'Active reader did not see the reconciled projection'

    $afterCutover = [guid]::NewGuid()
    Invoke-MySql "INSERT INTO orders(id,amount,currency,version) VALUES ('$afterCutover',50.00,'USD',1)"
    $after = @(Read-Records $rebuilt 4)
    if ($after[3].after.id -ne "$afterCutover" -or $after[3].op -ne 'c') { throw 'Cutover did not preserve live CDC' }
    Save-Projection 'rebuilt' @($after[3])
    Assert-Projection @(Invoke-MySql $sourceQuery) @(Invoke-MySql $activeQuery) 'Active projection did not follow live changes after cutover'
    Assert-Projection $oldRows @(Invoke-MySql "SELECT id,amount,currency,version FROM projection_lab.order_rows WHERE generation='old' ORDER BY id") 'Old projection changed during cutover'
    'MySQL projection cutover verified: old reader stayed on 2 rows before switch; rebuilt reader showed 3 reconciled rows and then 4 after live CDC'
} finally {
    try { Invoke-Lab @('down','--volumes') } finally { $env:SOURCE_EOS_SUPPORT = $previousMode }
}
