$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.security.yaml'
$env:LAB_SECURITY_DIR = Join-Path ([IO.Path]::GetTempPath()) "kafka-security-$([guid]::NewGuid())"
$env:LAB_SECURITY_ADMIN = [guid]::NewGuid().ToString('N')
$env:LAB_SECURITY_WORKER = [guid]::NewGuid().ToString('N')
$env:LAB_SECURITY_STORE = [guid]::NewGuid().ToString('N')
$broker = 'kafka:29092'
$started = $false

function Write-Client([string]$Name, [string]$User, [string]$Password) {
    @"
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="$User" password="$Password";
ssl.truststore.location=/run/kafka-security/trust.p12
ssl.truststore.type=PKCS12
ssl.truststore.password=$env:LAB_SECURITY_STORE
ssl.endpoint.identification.algorithm=https
request.timeout.ms=5000
default.api.timeout.ms=8000
"@ | Set-Content -Encoding utf8 (Join-Path $env:LAB_SECURITY_DIR "$Name.properties")
}

function Invoke-Kafka([string[]]$Arguments) {
    $output = docker compose -f $compose exec -T kafka @Arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw ($output | Out-String) }
    return $output
}

function Test-Rejected([string]$Expected, [scriptblock]$Action) {
    $result = & $Action 2>&1 | Out-String
    if ($result -notmatch $Expected) { throw "Expected $Expected, got $result" }
    "Verified $Expected"
}

try {
    New-Item -ItemType Directory -Path $env:LAB_SECURITY_DIR | Out-Null
    $key = Join-Path $env:LAB_SECURITY_DIR 'broker.p12'
    $trust = Join-Path $env:LAB_SECURITY_DIR 'trust.p12'
    $cert = Join-Path $env:LAB_SECURITY_DIR 'broker.cer'
    keytool -genkeypair -alias kafka -keyalg RSA -keysize 2048 -validity 2 -dname 'CN=kafka' -ext SAN=dns:kafka -storetype PKCS12 -keystore $key -storepass:env LAB_SECURITY_STORE -keypass:env LAB_SECURITY_STORE
    if ($LASTEXITCODE -ne 0) { throw 'Key generation failed' }
    keytool -exportcert -alias kafka -keystore $key -storepass:env LAB_SECURITY_STORE -file $cert
    if ($LASTEXITCODE -ne 0) { throw 'Certificate export failed' }
    keytool -importcert -noprompt -alias kafka -file $cert -storetype PKCS12 -keystore $trust -storepass:env LAB_SECURITY_STORE
    if ($LASTEXITCODE -ne 0) { throw 'Truststore setup failed' }
    Write-Client admin admin $env:LAB_SECURITY_ADMIN
    Write-Client worker worker $env:LAB_SECURITY_WORKER
    Write-Client wrong worker ([guid]::NewGuid().ToString('N'))

    $started = $true
    docker compose -f $compose up -d
    if ($LASTEXITCODE -ne 0) { throw 'Security broker startup failed' }
    $adminConfig = '/run/kafka-security/admin.properties'
    $workerConfig = '/run/kafka-security/worker.properties'
    $deadline = [DateTime]::UtcNow.AddSeconds(65)
    do {
        $ready = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server $broker --command-config $adminConfig --list 2>&1
        if ($LASTEXITCODE -eq 0) { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw ($ready | Out-String) }
        Start-Sleep -Seconds 1
    } while ($true)

    $suffix = [guid]::NewGuid().ToString('N')
    $allowed = "lab.sec.allowed.$suffix"
    $denied = "lab.sec.denied.$suffix"
    $group = "lab-sec-worker-$suffix"
    $txn = "lab-sec-txn-$suffix"
    foreach ($topic in @($allowed, $denied)) {
        Invoke-Kafka @('/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', $broker, '--command-config', $adminConfig, '--create', '--topic', $topic, '--partitions', '1', '--replication-factor', '1')
    }
    $acl = @('/opt/kafka/bin/kafka-acls.sh', '--bootstrap-server', $broker, '--command-config', $adminConfig, '--add', '--allow-principal', 'User:worker')
    Invoke-Kafka ($acl + @('--operation', 'Read', '--operation', 'Write', '--topic', $allowed))
    Invoke-Kafka ($acl + @('--operation', 'Read', '--group', $group))
    Invoke-Kafka ($acl + @('--operation', 'Write', '--transactional-id', $txn))

    $produce = @('/opt/kafka/bin/kafka-console-producer.sh', '--bootstrap-server', $broker, '--producer.config', $workerConfig, '--producer-property', 'enable.idempotence=false', '--sync')
    $send = 'authorized' | docker compose -f $compose exec -T kafka @produce --topic $allowed 2>&1
    if ($LASTEXITCODE -ne 0 -or ($send | Out-String) -match 'Exception|ERROR') { throw "Authorized produce failed: $send" }
    $consume = @('/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', $broker, '--consumer.config', $workerConfig, '--topic', $allowed, '--from-beginning', '--max-messages', '1', '--timeout-ms', '7000')
    $read = Invoke-Kafka ($consume + @('--group', $group))
    if ($read -notcontains 'authorized') { throw 'Authorized consumer did not read the fixture' }

    Test-Rejected 'SslAuthenticationException|SSLHandshakeException|No subject alternative' {
        docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --command-config $adminConfig --list
    }
    Test-Rejected 'SaslAuthenticationException|Authentication failed' {
        docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server $broker --command-config /run/kafka-security/wrong.properties --list
    }
    Test-Rejected 'TopicAuthorizationException' {
        'denied' | docker compose -f $compose exec -T kafka @produce --topic $denied
    }
    Test-Rejected 'GroupAuthorizationException' {
        docker compose -f $compose exec -T kafka @consume --group "$group-wrong"
    }
    $perf = @('/opt/kafka/bin/kafka-producer-perf-test.sh', '--topic', $allowed, '--num-records', '1', '--record-size', '128', '--throughput', '1', '--producer.config', $workerConfig, '--producer-props', "bootstrap.servers=$broker", 'max.block.ms=8000', '--transaction-duration-ms', '1000')
    $written = Invoke-Kafka ($perf + @('--transactional-id', $txn))
    if (($written | Out-String) -notmatch '1 records sent') { throw 'Authorized transaction did not report a write' }
    $committed = Invoke-Kafka @('/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', $broker,
        '--consumer.config', $workerConfig, '--topic', $allowed, '--partition', '0', '--offset', '1',
        '--isolation-level', 'read_committed', '--max-messages', '1', '--timeout-ms', '7000',
        '--property', 'print.value=false', '--property', 'print.offset=true')
    if (($committed | Out-String) -notmatch 'Offset:\s*1') { throw 'Could not read the committed transactional record' }
    Test-Rejected 'TransactionalIdAuthorizationException' {
        docker compose -f $compose exec -T kafka @perf --transactional-id "$txn-wrong"
    }
    'TLS hostname validation, SASL login and topic/group/transaction ACL verified'
} finally {
    if ($started) {
        docker compose -f $compose down
        if ($LASTEXITCODE -ne 0) { throw 'Security lab cleanup failed' }
    }
    foreach ($name in @('broker.p12','trust.p12','broker.cer','admin.properties','worker.properties','wrong.properties')) {
        $path = Join-Path $env:LAB_SECURITY_DIR $name
        if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
    }
    if (Test-Path -LiteralPath $env:LAB_SECURITY_DIR) { Remove-Item -LiteralPath $env:LAB_SECURITY_DIR }
}
