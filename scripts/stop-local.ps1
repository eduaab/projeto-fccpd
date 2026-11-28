$ErrorActionPreference = "Continue"

$RootDir = Split-Path -Parent $PSScriptRoot
$RuntimeDir = Join-Path $RootDir ".local-runtime"
$PgDataDir = Join-Path $RuntimeDir "pgdata"
$PidsFile = Join-Path $RuntimeDir "pids.json"
$PgBin = "C:\Program Files\PostgreSQL\18\bin"

if (Test-Path $PidsFile) {
    $state = Get-Content -Raw $PidsFile | ConvertFrom-Json
    # Encerrar na ordem inversa (gateway -> serviços -> broker)
    $reversed = @($state.services)
    [Array]::Reverse($reversed)
    foreach ($svc in $reversed) {
        if ($svc.pid) {
            $proc = Get-Process -Id $svc.pid -ErrorAction SilentlyContinue
            if ($proc) {
                Write-Host "[STOP] Encerrando $($svc.name) (PID=$($svc.pid))..." -ForegroundColor Yellow
                Stop-Process -Id $svc.pid -Force -ErrorAction SilentlyContinue
            }
        }
    }
    Remove-Item $PidsFile -Force -ErrorAction SilentlyContinue
}

if (Test-Path (Join-Path $PgDataDir "postmaster.pid")) {
    Write-Host "[STOP] Encerrando PostgreSQL isolado..." -ForegroundColor Yellow
    & "$PgBin\pg_ctl.exe" -D $PgDataDir stop -m fast | Out-Null
}

Write-Host "[STOP] Ambiente local encerrado." -ForegroundColor Green
