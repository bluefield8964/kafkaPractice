$ErrorActionPreference = 'Stop'
$port = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
$compose = Join-Path $PSScriptRoot '../infra/compose.yaml'
$order = Invoke-RestMethod -Uri "http://127.0.0.1:$port/orders" -Method Post -ContentType 'application/json' -Body '{"amount":20.01,"currency":"TWD"}' -TimeoutSec 10
$id = ([guid]$order.orderId).ToString()

function Invoke-LabSql([string]$Query) {
    $result = docker compose -f $compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce -N shop -e $Query
    if ($LASTEXITCODE -ne 0) { throw 'Lab SQL failed' }
    return $result
}

function Wait-ForProjection([string]$Condition, [string]$Expected) {
    $deadline = [DateTime]::UtcNow.AddSeconds(35)
    do {
        $actual = Invoke-LabSql "SELECT COUNT(*) FROM order_projection WHERE id = '$id' $Condition"
        if ($actual -eq $Expected) { return }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Projection did not converge for $id" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

Wait-ForProjection 'AND amount = 20.01 AND version = 1' '1'
Invoke-LabSql "UPDATE orders SET amount = 21.02, version = 2 WHERE id = '$id'" | Out-Null
Wait-ForProjection 'AND amount = 21.02 AND version = 2' '1'
Invoke-LabSql "DELETE FROM orders WHERE id = '$id'" | Out-Null
Wait-ForProjection '' '0'
Write-Output "CDC insert, update and delete verified for $id"
