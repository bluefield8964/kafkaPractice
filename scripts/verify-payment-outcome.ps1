param([switch]$Scheduled, [int]$PeerPort)
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$port = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
$base = "http://127.0.0.1:$port/lab/payment-outcome"
$topic = 'lab.dossier.payment-unknown'
$group = 'lab-dossier-payment'

function Invoke-LabSql([string]$Query) {
    $result = docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce -N shop -e $Query
    if ($LASTEXITCODE -ne 0) { throw 'Payment lab SQL failed' }
    return $result
}

function Assert-Debit([guid]$Key, [string]$Expected) {
    $result = Invoke-LabSql "SELECT CONCAT(COUNT(*), ':', COALESCE(SUM(amount), 0)) FROM lab_provider_debit WHERE payment_key='$Key'"
    if ($result -ne $Expected) { throw "Expected ledger $Expected, got $result" }
}

function Send-Charge([guid]$Key) {
    "$Key`tcharge" | docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic $topic --sync --property parse.key=true --producer-property acks=all
    if ($LASTEXITCODE -ne 0) { throw 'Charge fixture publication failed' }
}

function Wait-ForGroup {
    $deadline = [DateTime]::UtcNow.AddSeconds(35)
    do {
        $lines = docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group $group 2>$null
        $rows = @($lines | Where-Object { $_ -match '^\s*lab-dossier-payment\s+lab\.dossier\.payment-unknown\s+' })
        if ($LASTEXITCODE -eq 0 -and $rows.Count -eq 3) {
            $pending = @($rows | Where-Object {
                $columns = $_.Trim() -split '\s+'
                $columns[5] -ne '0' -and $columns[4] -ne '0'
            })
            if (-not $pending.Count) { return }
        }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Payment group did not commit the fixture' }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

function Confirm-ViaQuery([guid]$Key) {
    foreach ($attempt in 1..2) {
        $result = Invoke-RestMethod -Method Post -Uri "$base/$Key/reconcile" -TimeoutSec 10
        if ($result.state -ne 'CONFIRMED') { throw "Reconciliation $attempt did not confirm $Key" }
        Assert-Debit $Key '1:42.00'
    }
}

if ($PeerPort) {
    if ($Scheduled -or $PeerPort -eq [int]$port) { throw 'Peer verification requires two distinct application ports' }
    $peer = "http://127.0.0.1:$PeerPort/lab/payment-outcome"
    $key = [guid]::NewGuid()
    Invoke-LabSql "INSERT INTO lab_payment_intent VALUES ('$key','PENDING')" | Out-Null
    Assert-Debit $key '0:0.00'
    $client = [Net.Http.HttpClient]::new()
    $client.Timeout = [TimeSpan]::FromSeconds(10)
    try {
        $requests = @(
            $client.PostAsync("$base/$key/reconcile", $null)
            $client.PostAsync("$peer/$key/reconcile", $null)
        )
        foreach ($request in $requests) {
            $response = $request.GetAwaiter().GetResult()
            try {
                $null = $response.EnsureSuccessStatusCode()
                $receipt = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult() | ConvertFrom-Json
                if ($receipt.state -ne 'CONFIRMED') { throw 'Expected confirmation from both instances' }
            } finally {
                $response.Dispose()
            }
        }
        Assert-Debit $key '1:42.00'
        "Two service instances reconciled payment $key with one durable debit"
    } finally {
        $client.Dispose()
    }
    return
}

if ($Scheduled) {
    $withDebit = [guid]::NewGuid()
    $withoutDebit = [guid]::NewGuid()
    $rejected = [guid]::NewGuid()
    Invoke-LabSql "START TRANSACTION; INSERT INTO lab_payment_intent VALUES ('$withDebit','PENDING'),('$withoutDebit','PENDING'),('$rejected','PENDING'); INSERT INTO lab_provider_rejection VALUES ('$rejected'); INSERT INTO lab_provider_debit VALUES ('$withDebit',42.00); COMMIT;" | Out-Null
    $deadline = [DateTime]::UtcNow.AddSeconds(35)
    do {
        $confirmed = Invoke-LabSql "SELECT COUNT(*) FROM lab_payment_intent WHERE state='CONFIRMED' AND payment_key IN ('$withDebit','$withoutDebit')"
        if ($confirmed -eq '2' -and (Invoke-LabSql "SELECT state FROM lab_payment_intent WHERE payment_key='$rejected'") -eq 'REJECTED') { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Scheduled reconciliation did not confirm both intents' }
        Start-Sleep -Milliseconds 500
    } while ($true)
    Assert-Debit $withDebit '1:42.00'
    Assert-Debit $withoutDebit '1:42.00'
    $result = Invoke-RestMethod -Method Post -Uri "$base/$rejected/reconcile" -TimeoutSec 10
    if ($result.state -ne 'REJECTED') { throw 'Rejected payment did not remain terminal' }
    Assert-Debit $rejected '0:0.00'
    'Scheduled scan confirmed two intents with one debit each and finalized the rejected intent without a debit'
    return
}

$charged = [guid]::NewGuid()
Send-Charge $charged
Wait-ForGroup
$state = Invoke-RestMethod -Uri "$base/$charged" -TimeoutSec 10
if ($state.state -ne 'PENDING') { throw 'Lost response must leave a pending intent' }
Assert-Debit $charged '1:42.00'
Send-Charge $charged
Wait-ForGroup
$state = Invoke-RestMethod -Uri "$base/$charged" -TimeoutSec 10
if ($state.state -ne 'PENDING') { throw 'Kafka redelivery must not invent confirmation' }
Assert-Debit $charged '1:42.00'
Confirm-ViaQuery $charged
'Provider committed before reply loss; Kafka redelivery kept PENDING and reconciliation confirmed one debit'

$missing = [guid]::NewGuid()
Invoke-LabSql "INSERT INTO lab_payment_intent VALUES ('$missing', 'PENDING')" | Out-Null
Assert-Debit $missing '0:0.00'
Confirm-ViaQuery $missing
'Intent persisted before provider call; reconciliation submitted once with the original key'
