param([switch]$ConfirmLab)
$ErrorActionPreference = 'Stop'
if (-not $ConfirmLab) { throw 'Supply -ConfirmLab to stop one broker in the HA lab.' }

function Wait-ForState([string]$Broker, [scriptblock]$MatchesState) {
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    do {
        $state = & "$PSScriptRoot/quorum.ps1" -Broker $Broker | Out-String
        if (& $MatchesState $state) { return $state }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'HA state did not converge' }
        Start-Sleep -Milliseconds 750
    } while ($true)
}

$before = Wait-ForState 'broker1' {
    param($Output)
    [regex]::Matches($Output, 'Isr:\s+[123],[123],[123]').Count -eq 3
}
$leader = [regex]::Match($before, 'Partition:\s+0\s+Leader:\s+([123])').Groups[1].Value
if (-not $leader) { throw 'Unable to identify partition 0 leader' }
$target = "broker$leader"
$observer = if ($target -eq 'broker1') { 'broker2' } else { 'broker1' }

try {
    & "$PSScriptRoot/fail-broker.ps1" -Broker $target -ConfirmLab
    $during = Wait-ForState $observer {
        param($Output)
        $newLeader = [regex]::Match($Output, 'Partition:\s+0\s+Leader:\s+([123])').Groups[1].Value
        $newLeader -and $newLeader -ne $leader -and
            [regex]::Matches($Output, 'Isr:\s+[123],[123](?!,)').Count -eq 3
    }
    Write-Output $during
} finally {
    & "$PSScriptRoot/recover-broker.ps1" -Broker $target
}

Wait-ForState $observer {
    param($Output)
    [regex]::Matches($Output, 'Isr:\s+[123],[123],[123]').Count -eq 3
}
