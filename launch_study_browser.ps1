$serverScript = Join-Path $PSScriptRoot "serve_study_dashboard.ps1"
$dashboardUrl = "http://127.0.0.1:8765/study_dashboard.html"

$browserCandidates = @(
    "C:\Program Files\Google\Chrome\Application\chrome.exe",
    "C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    "C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
)

$browser = $browserCandidates | Where-Object { Test-Path $_ } | Select-Object -First 1

if (-not $browser) {
    Write-Host "Chrome or Edge was not found. Starting local server and opening default browser..."
    Start-Process powershell -ArgumentList @("-ExecutionPolicy", "Bypass", "-File", $serverScript)
    Start-Sleep -Seconds 2
    Start-Process $dashboardUrl
    exit 0
}

Start-Process powershell -ArgumentList @("-ExecutionPolicy", "Bypass", "-File", $serverScript)
Start-Sleep -Seconds 2

Start-Process -FilePath $browser -ArgumentList @(
    "--new-window",
    "--app=$dashboardUrl"
)
