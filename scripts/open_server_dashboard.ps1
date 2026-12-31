# Opens the dashboard of the bot running on the server: SSH tunnel + browser.
#     .\scripts\open_server_dashboard.ps1
# The tunnel reconnects by itself after a sleep or a network cut. Close this window to close it.
# The bot on the server is not affected.
param([int]$Port = 8051, [switch]$NoBrowser)

$ipFile = "$HOME\.oci\trading-bot.ip"
$key = "$HOME\.ssh\oracle_bot.key"
foreach ($f in $ipFile, $key) { if (-not (Test-Path $f)) { Write-Host "Missing file: $f" -ForegroundColor Red; Read-Host "Press Enter"; exit 1 } }
$ip = (Get-Content $ipFile -Raw).Trim()
$url = "http://127.0.0.1:$Port"
$Host.UI.RawUI.WindowTitle = "Dashboard - server bot"

function Test-Dashboard { try { (Invoke-WebRequest $url -UseBasicParsing -TimeoutSec 5).StatusCode -eq 200 } catch { $false } }
function Wait-Dashboard($Seconds, $Process) {
    $end = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $end) {
        if ($Process -and $Process.HasExited) { return $false }
        if (Test-Dashboard) { return $true }
        Start-Sleep 1
    }
    return $false
}

# One tunnel at a time: a second start only opens the browser on the first one.
$mutex = New-Object Threading.Mutex($false, "TradingBotDashboardTunnel$Port")
try { $first = $mutex.WaitOne(0) } catch [Threading.AbandonedMutexException] { $first = $true }
if (-not $first) {
    Write-Host "Already open in another window, waiting for the page..."
    if (Wait-Dashboard 60) { if (-not $NoBrowser) { Start-Process $url }; exit 0 }
    Write-Host "The other window cannot reach the server. Check the internet connection." -ForegroundColor Red
    Read-Host "Press Enter"; exit 1
}

$opened = $false
while ($true) {
    Write-Host "$(Get-Date -Format 'HH:mm:ss') Connecting to the server..."
    $forward = @('-L', "127.0.0.1:${Port}:127.0.0.1:8050")
    # Also answer on the address the PC dashboard used (old bookmarks), unless something still uses it.
    if (-not (Get-NetTCPConnection -LocalPort 8050 -State Listen -ErrorAction SilentlyContinue)) { $forward += '-L', '127.0.0.1:8050:127.0.0.1:8050' }
    $ssh = Start-Process ssh -NoNewWindow -PassThru -ArgumentList (@('-N') + $forward + @('-i', "`"$key`"",
        '-o', 'ExitOnForwardFailure=yes', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
        '-o', 'ServerAliveInterval=10', '-o', 'ServerAliveCountMax=2', "ubuntu@$ip"))
    try {
        if (Wait-Dashboard 30 $ssh) {
            Write-Host "$(Get-Date -Format 'HH:mm:ss') Connected: $url" -ForegroundColor Green
            if (-not $opened) {
                Write-Host "KEEP THIS WINDOW OPEN (minimized is fine). Closing it does not stop the bot."
                if (-not $NoBrowser) { Start-Process $url }
                $opened = $true
            }
            $ssh.WaitForExit()
            Write-Host "$(Get-Date -Format 'HH:mm:ss') Connection lost, reconnecting..." -ForegroundColor Yellow
        } else { Write-Host "No answer from the server, trying again in 10 s (is the internet working?)" -ForegroundColor Yellow }
    } finally { if (-not $ssh.HasExited) { $ssh.Kill() } }
    Start-Sleep $(if ($opened) { 3 } else { 10 })
}