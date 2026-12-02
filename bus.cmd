@echo off
rem agent-bus CLI entry point for Windows. Requires node on PATH.
rem usage: bus.cmd status | bus.cmd send --from me --to other --subject hi --body hello
where node >nul 2>nul
if errorlevel 1 (
  echo [bus] node was not found in PATH
  exit /b 1
)
node "%~dp0bus.mjs" %*
