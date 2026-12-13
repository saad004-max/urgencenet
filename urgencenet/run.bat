@echo off
REM Double-click launcher: runs ./run.sh through Git Bash. Usage: run.bat [all|start|batch|stream|graph|ui|status|stop|reset]
set "GITBASH=C:\Program Files\Git\bin\bash.exe"
if not exist "%GITBASH%" set "GITBASH=%LOCALAPPDATA%\Programs\Git\bin\bash.exe"
if not exist "%GITBASH%" (
  echo Git Bash introuvable. Installe Git for Windows : https://git-scm.com
  pause
  exit /b 1
)
set "CMD=%~1"
if "%CMD%"=="" set "CMD=all"
"%GITBASH%" "%~dp0run.sh" %CMD%
pause
