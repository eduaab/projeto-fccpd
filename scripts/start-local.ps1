param(
    [switch]$SkipBuild,
    [switch]$CleanData
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
$RuntimeDir = Join-Path $RootDir ".local-runtime"
$PgDataDir = Join-Path $RuntimeDir "pgdata"
$AmqpDir = Join-Path $RuntimeDir "amqp-store"
$LogsDir = Join-Path $RuntimeDir "logs"
$PidsFile = Join-Path $RuntimeDir "pids.json"
$PgPort = 5433
$PgBin = "C:\Program Files\PostgreSQL\18\bin"

if (-not (Test-Path (Join-Path $PgBin "pg_ctl.exe"))) {
    throw "PostgreSQL 18 não encontrado em $PgBin. Ajuste `$PgBin ou use docker compose."
}

if ($CleanData) {
    Write-Host "[SETUP] Limpando dados anteriores em .local-runtime..." -ForegroundColor Yellow
    if (Test-Path (Join-Path $PSScriptRoot "stop-local.ps1")) {
        & (Join-Path $PSScriptRoot "stop-local.ps1") | Out-Null
    }
    if (Test-Path $RuntimeDir) {
        Remove-Item -Recurse -Force $RuntimeDir
    }
}

New-Item -ItemType Directory -Force -Path $RuntimeDir, $AmqpDir, $LogsDir | Out-Null

# Encerrar eventuais processos antigos deste projeto antes de subir novamente
if (Test-Path $PidsFile) {
    & (Join-Path $PSScriptRoot "stop-local.ps1") | Out-Null
}

if (-not $SkipBuild) {
    Write-Host "[BUILD] Compilando módulos Maven..." -ForegroundColor Cyan
    Push-Location $RootDir
    try {
        & "$RootDir\mvnw.cmd" package -DskipTests
        if ($LASTEXITCODE -ne 0) {
            throw "Falha ao compilar os módulos Maven."
        }
    } finally {
        Pop-Location
    }
}

# 1. PostgreSQL 18 isolado na porta 5433
if (-not (Test-Path (Join-Path $PgDataDir "PG_VERSION"))) {
    Write-Host "[POSTGRES] Inicializando cluster isolado em $PgDataDir (porta $PgPort)..." -ForegroundColor Cyan
    & "$PgBin\initdb.exe" -D $PgDataDir -U monitoria -A trust --encoding=UTF8 --locale=C | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Falha no initdb.exe"
    }
}

$pgReady = & "$PgBin\pg_isready.exe" -h 127.0.0.1 -p $PgPort -U monitoria 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "[POSTGRES] Iniciando PostgreSQL na porta $PgPort..." -ForegroundColor Cyan
    $pgLog = Join-Path $LogsDir "postgres.log"
    & "$PgBin\pg_ctl.exe" -D $PgDataDir -l $pgLog -o "-p $PgPort -h 127.0.0.1" start
    if ($LASTEXITCODE -ne 0) {
        throw "Falha ao iniciar PostgreSQL na porta $PgPort"
    }
}

$dbExists = ((& "$PgBin\psql.exe" -h 127.0.0.1 -p $PgPort -U monitoria -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='monitoria_db'") | Out-String).Trim()
if ($dbExists -ne "1") {
    Write-Host "[POSTGRES] Criando banco monitoria_db..." -ForegroundColor Cyan
    & "$PgBin\psql.exe" -h 127.0.0.1 -p $PgPort -U monitoria -d postgres -c "CREATE DATABASE monitoria_db;" | Out-Null
}

Write-Host "[POSTGRES] Aplicando schema infra\postgres\init.sql..." -ForegroundColor Cyan
& "$PgBin\psql.exe" -h 127.0.0.1 -p $PgPort -U monitoria -d monitoria_db -v ON_ERROR_STOP=1 -f (Join-Path $RootDir "infra\postgres\init.sql") | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw "Falha ao aplicar infra\postgres\init.sql"
}

function Wait-TcpPort([string]$HostName, [int]$Port, [int]$TimeoutSec = 45) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        $client = New-Object System.Net.Sockets.TcpClient
        try {
            $async = $client.BeginConnect($HostName, $Port, $null, $null)
            if ($async.AsyncWaitHandle.WaitOne(300, $false) -and $client.Connected) {
                $client.EndConnect($async)
                return $true
            }
        } catch {
        } finally {
            $client.Close()
        }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

function Wait-HttpHealth([string]$Url, [int]$TimeoutSec = 60) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        try {
            $resp = Invoke-RestMethod -Uri $Url -TimeoutSec 2
            if ($resp.status -eq "UP") {
                return $true
            }
        } catch {
        }
        Start-Sleep -Milliseconds 400
    }
    return $false
}

function Start-JavaService([string]$Name, [string]$JarRelPath, [string[]]$JvmProps, [int]$Port, [string]$HealthUrl) {
    $jarPath = Join-Path $RootDir $JarRelPath
    if (-not (Test-Path $jarPath)) {
        throw "JAR não encontrado: $jarPath"
    }
    $outLog = Join-Path $LogsDir "$Name.out.log"
    $errLog = Join-Path $LogsDir "$Name.err.log"
    $argList = @() + $JvmProps + @("-jar", $jarPath)

    Write-Host "[START] Iniciando $Name na porta $Port..." -ForegroundColor Cyan
    $proc = Start-Process -FilePath "java" -ArgumentList $argList -WorkingDirectory $RootDir `
        -RedirectStandardOutput $outLog -RedirectStandardError $errLog -WindowStyle Hidden -PassThru

    if ($HealthUrl) {
        if (-not (Wait-HttpHealth -Url $HealthUrl -TimeoutSec 60)) {
            throw "Serviço $Name não ficou saudável em $HealthUrl. Veja $outLog / $errLog"
        }
    } else {
        if (-not (Wait-TcpPort -HostName "127.0.0.1" -Port $Port -TimeoutSec 45)) {
            throw "Serviço $Name não abriu porta $Port. Veja $outLog / $errLog"
        }
    }

    Write-Host "[OK] $Name pronto (PID=$($proc.Id), porta=$Port)" -ForegroundColor Green
    return [ordered]@{
        name = $Name
        pid = $proc.Id
        port = $Port
        jar = $JarRelPath
        jvmProps = $JvmProps
        outLog = $outLog
        errLog = $errLog
    }
}

$services = @()

$services += Start-JavaService -Name "local-amqp-broker" `
    -JarRelPath "local-amqp-broker\target\local-amqp-broker-2.0.0.jar" `
    -JvmProps @("-Damqp.port=5672", "-Damqp.workDir=$AmqpDir") `
    -Port 5672 -HealthUrl $null

$dbProps = @(
    "-Dspring.datasource.url=jdbc:postgresql://127.0.0.1:$PgPort/monitoria_db",
    "-Dspring.datasource.username=monitoria",
    "-Dspring.datasource.password=",
    "-Dspring.rabbitmq.host=127.0.0.1",
    "-Dspring.rabbitmq.port=5672"
)

$services += Start-JavaService -Name "agendamento-1" `
    -JarRelPath "agendamento-service\target\agendamento-service-2.0.0.jar" `
    -JvmProps ($dbProps + @("-Dserver.port=8081", "-Dapp.instance-id=agendamento-1")) `
    -Port 8081 -HealthUrl "http://127.0.0.1:8081/actuator/health"

$services += Start-JavaService -Name "agendamento-2" `
    -JarRelPath "agendamento-service\target\agendamento-service-2.0.0.jar" `
    -JvmProps ($dbProps + @("-Dserver.port=8082", "-Dapp.instance-id=agendamento-2")) `
    -Port 8082 -HealthUrl "http://127.0.0.1:8082/actuator/health"

$services += Start-JavaService -Name "notificacao-service" `
    -JarRelPath "notificacao-service\target\notificacao-service-2.0.0.jar" `
    -JvmProps ($dbProps + @("-Dserver.port=8083")) `
    -Port 8083 -HealthUrl "http://127.0.0.1:8083/actuator/health"

$services += Start-JavaService -Name "analytics-service" `
    -JarRelPath "analytics-service\target\analytics-service-2.0.0.jar" `
    -JvmProps ($dbProps + @("-Dserver.port=8084")) `
    -Port 8084 -HealthUrl "http://127.0.0.1:8084/actuator/health"

$services += Start-JavaService -Name "api-gateway" `
    -JarRelPath "api-gateway\target\api-gateway-2.0.0.jar" `
    -JvmProps @(
        "-Dserver.port=8080",
        "-Dgateway.agendamento-upstreams=http://127.0.0.1:8081,http://127.0.0.1:8082",
        "-Dgateway.notificacao-upstream=http://127.0.0.1:8083",
        "-Dgateway.analytics-upstream=http://127.0.0.1:8084"
    ) `
    -Port 8080 -HealthUrl "http://127.0.0.1:8080/actuator/health"

$state = [ordered]@{
    postgresPort = $PgPort
    pgDataDir = $PgDataDir
    services = $services
}
$state | ConvertTo-Json -Depth 5 | Set-Content -Path $PidsFile -Encoding UTF8

Write-Host ""
Write-Host "=== SISTEMA DISTRIBUÍDO NO AR ===" -ForegroundColor Green
Write-Host "Dashboard & API Gateway : http://127.0.0.1:8080"
Write-Host "Status do Cluster       : http://127.0.0.1:8080/gateway/status"
Write-Host "Agendamento Réplica 1   : http://127.0.0.1:8081"
Write-Host "Agendamento Réplica 2   : http://127.0.0.1:8082"
Write-Host "Notificação Service     : http://127.0.0.1:8083"
Write-Host "Analytics Service       : http://127.0.0.1:8084"
Write-Host "PostgreSQL Isolado      : 127.0.0.1:$PgPort (db=monitoria_db, user=monitoria)"
Write-Host "Broker AMQP 0-9-1       : 127.0.0.1:5672"
