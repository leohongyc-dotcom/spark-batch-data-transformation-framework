@echo off
rem ============================================================
rem  Spark Batch Data Transformation Framework - live demo
rem  Double-click this file. It needs no PowerShell knowledge.
rem  All port / environment handling lives in demo\live\start.ps1
rem ============================================================
setlocal
chcp 65001 >nul
cd /d "%~dp0"

powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0demo\live\start.ps1"
echo.
echo [demo] server stopped.
pause
