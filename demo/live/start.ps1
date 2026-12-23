# 启动实时运行演示台（Windows / PowerShell）
# 用法：双击项目根目录的「启动演示台.cmd」，或右键本文件 →「使用 PowerShell 运行」

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Set-Location -LiteralPath $root

$py = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Test-Path $py)) {
    Write-Host "找不到虚拟环境解释器：$py" -ForegroundColor Red
    Write-Host '请先在项目根目录执行：python -m venv .venv  &&  .\.venv\Scripts\python.exe -m pip install -e ".[dev]"' -ForegroundColor Yellow
    Read-Host '按回车退出'
    exit 1
}

function Find-JavaHome {
    if ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) { return $env:JAVA_HOME }
    foreach ($dir in @('C:\Program Files\Eclipse Adoptium', 'C:\Program Files\Java', 'D:\', 'C:\')) {
        $hit = Get-ChildItem -LiteralPath $dir -Directory -ErrorAction SilentlyContinue |
            Where-Object { $_.Name -match 'jdk|jre' -and (Test-Path (Join-Path $_.FullName 'bin\java.exe')) } |
            Sort-Object Name -Descending | Select-Object -First 1
        if ($hit) { return $hit.FullName }
    }
    return $null
}

function Find-HadoopHome {
    if ($env:HADOOP_HOME -and (Test-Path (Join-Path $env:HADOOP_HOME 'bin\winutils.exe'))) { return $env:HADOOP_HOME }
    foreach ($dir in @('D:\hadoop', 'C:\hadoop', 'E:\hadoop')) {
        if (Test-Path (Join-Path $dir 'bin\winutils.exe')) { return $dir }
    }
    return $null
}

# Spark 在 Windows 上需要 winutils 在 PATH 里，worker 进程要指向同一个解释器
$javaHome = Find-JavaHome
if ($javaHome) { $env:JAVA_HOME = $javaHome } else { Write-Host '未找到 JDK，请设置 JAVA_HOME' -ForegroundColor Yellow }

$hadoopHome = Find-HadoopHome
if ($hadoopHome) {
    $env:HADOOP_HOME = $hadoopHome
    if ($env:PATH -notlike "*$hadoopHome\bin*") { $env:PATH = "$hadoopHome\bin;$env:PATH" }
} else {
    Write-Host '未找到 winutils.exe（HADOOP_HOME），写 parquet 时会失败' -ForegroundColor Yellow
}

$env:PYSPARK_PYTHON = $py
$env:PYSPARK_DRIVER_PYTHON = $py
if (-not $env:SPARK_LOCAL_IP) { $env:SPARK_LOCAL_IP = '127.0.0.1' }

Write-Host ''

# ---- 选端口：优先 STF_DEMO_PORT（默认 8777），被系统保留就往后找 ----
$preferred = if ($env:STF_DEMO_PORT) { [int]$env:STF_DEMO_PORT } else { 8777 }

try {
    $null = Invoke-WebRequest "http://127.0.0.1:$preferred/api/state" -TimeoutSec 2 -UseBasicParsing
    Write-Host "  演示台已在运行：http://127.0.0.1:$preferred" -ForegroundColor Green
    Start-Process "http://127.0.0.1:$preferred"
    exit 0
} catch { }

$port = $null
for ($p = $preferred; $p -lt $preferred + 20; $p++) {
    $probe = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, $p)
    try { $probe.Start(); $probe.Stop(); $port = $p; break } catch { }
}
if (-not $port) {
    Write-Host '找不到可用端口（8777 起 20 个都被占用）' -ForegroundColor Red
    Read-Host '按回车退出'
    exit 1
}
$env:STF_DEMO_PORT = "$port"
$url = "http://127.0.0.1:$port"

Write-Host "  实时运行演示台  $url" -ForegroundColor Cyan
Write-Host "  JAVA_HOME   = $env:JAVA_HOME"
Write-Host "  HADOOP_HOME = $env:HADOOP_HOME"
Write-Host '  浏览器会自动打开，关闭本窗口或按 Ctrl+C 结束服务' -ForegroundColor DarkGray
Write-Host ''

# 服务起得比浏览器慢，延迟几秒再打开页面
Start-Process -FilePath 'powershell' -WindowStyle Hidden `
    -ArgumentList '-NoProfile', '-Command', "Start-Sleep -Seconds 4; Start-Process '$url'"

& $py (Join-Path $PSScriptRoot 'server.py')
