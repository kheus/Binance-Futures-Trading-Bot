<#
.SYNOPSIS
  Run by the Windows task "Trading bot (testnet)" at sign-in: waits for the internet and
  PostgreSQL, then calls start_bot.ps1. TESTNET ONLY: it refuses to start on any other Binance
  network, so live trading is always started by hand. Writes to logs\autostart.log.

  Turn it off:  Disable-ScheduledTask -TaskName "Trading bot (testnet)"
#>
param(
    [string]$ConfigPath = (Join-Path (Split-Path -Parent $PSScriptRoot) "config\config.yaml"),
    [int]$WaitSeconds = 300
)
$root = Split-Path -Parent $PSScriptRoot
$testnet = "testnet.binancefuture.com"
New-Item -ItemType Directory -Force (Join-Path $root "logs") | Out-Null
function Write-Log([string]$text) {
    "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') $text" | Out-File (Join-Path $root "logs\autostart.log") -Append -Encoding utf8
}
function Test-Port([string]$name, [int]$port) {
    $c = New-Object Net.Sockets.TcpClient
    try { $c.ConnectAsync($name, $port).Wait(3000) -and $c.Connected } catch { $false } finally { $c.Close() }
}

try {
    $urls = @(Select-String -Path $ConfigPath -Pattern '^\s*base_url:\s*"?([^"\s#]+)' -ErrorAction Stop |
        ForEach-Object { $_.Matches[0].Groups[1].Value })
    if ($urls.Count -ne 1 -or $urls[0].TrimEnd('/') -ne "https://$testnet") {
        Write-Log "NOT STARTED: config.yaml is not set to the testnet. Start live trading by hand."
        exit 2
    }
    $limit = (Get-Date).AddSeconds($WaitSeconds)
    while (-not ((Test-Port $testnet 443) -and (Test-Port "localhost" 5432))) {
        if ((Get-Date) -gt $limit) { Write-Log "NOT STARTED: no internet or PostgreSQL after $WaitSeconds s"; exit 3 }
        Start-Sleep 5
    }
    & (Join-Path $PSScriptRoot "start_bot.ps1") -DbName trading_bot_testnet -NoBrowser *>&1 |
        ForEach-Object { Write-Log "$_" }
    Write-Log "done"
} catch {
    Write-Log "FAILED: $_"
    exit 1
}
