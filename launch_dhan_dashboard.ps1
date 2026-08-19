$port = 5757
$root = $PSScriptRoot

Write-Host "Starting Dhan MM dashboard on http://127.0.0.1:$port"
$env:DHAN_MM_PORT = "$port"
python "$root\dhan_mm_server.py"
