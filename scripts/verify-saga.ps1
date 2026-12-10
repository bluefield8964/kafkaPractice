$ErrorActionPreference = 'Stop'
$port = if ($env:ORDER_PORT) { $env:ORDER_PORT } else { 18080 }
$base = "http://127.0.0.1:$port/orders"
foreach ($scenario in @(
    @{ Amount = 12.34; State = 'CONFIRMED'; Payment = 'ACCEPTED'; Inventory = 'ACCEPTED' },
    @{ Amount = 1000.01; State = 'CANCELLED'; Payment = 'REVERSED'; Inventory = 'REJECTED' }
)) {
    $body = @{amount = $scenario.Amount; currency = 'TWD'} | ConvertTo-Json -Compress
    $order = Invoke-RestMethod -Method Post -Uri $base -Body $body -ContentType 'application/json' -TimeoutSec 10
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    do {
        $result = Invoke-RestMethod -Uri "$base/$($order.orderId)/status" -TimeoutSec 10
        if ($result.state -eq $scenario.State) {
            if ($result.payment -ne $scenario.Payment -or $result.inventory -ne $scenario.Inventory) {
                throw "Unexpected action outcomes for $($order.orderId)"
            }
            Write-Output "$($order.orderId): $($result.state), payment=$($result.payment), inventory=$($result.inventory)"
            break
        }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Saga timed out for $($order.orderId)" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}
