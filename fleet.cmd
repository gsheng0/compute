@echo off
rem fleet: the job queue command line (tools\fleet\README.md)
setlocal
set "PYTHONPATH=%~dp0;%PYTHONPATH%"
if "%FLEET_PYTHON%"=="" set "FLEET_PYTHON=python"
"%FLEET_PYTHON%" -m fleetlib.cli %*
