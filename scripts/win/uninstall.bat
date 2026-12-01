@echo off
rem ===========================================================================
rem  uninstall.bat - remove the Aella Server Windows service
rem
rem  Put this file next to aella.exe in the bin directory and run it there.
rem  It asks for administrator rights by itself.
rem
rem    uninstall.bat                      ask once, then remove service "aella"
rem    uninstall.bat --name aella2        remove another service, no question
rem
rem  Everything on the command line is handed over to
rem    aella.exe service uninstall
rem  so any option that command knows can be used here as well. Passing an
rem  option skips the confirmation, which makes this usable from a script.
rem
rem  Only the service is removed. The config file, the logs, the pid file and
rem  the data directory are left untouched.
rem
rem  Keep this file pure ASCII: non-ASCII comments in a .bat are read with the
rem  console code page and can break the parser on a CP936 system.
rem ===========================================================================
setlocal EnableExtensions

set "SCRIPT_NAME=%~nx0"
set "SCRIPT_HOME=%~dp0"
if "%SCRIPT_HOME:~-1%"=="\" set "SCRIPT_HOME=%SCRIPT_HOME:~0,-1%"

rem basedir is the parent of the directory holding this script
if not defined basedir for %%i in ("%SCRIPT_HOME%\..") do set "basedir=%%~fi"
if defined basedir if "%basedir:~-1%"=="\" set "basedir=%basedir:~0,-1%"

set "BIN=%basedir%\bin\aella.exe"
set "PID=%basedir%\var\aella.pid"
set "MARK=%TEMP%\aella-uninstall-elevated.marker"

rem --- administrator rights --------------------------------------------------
rem two independent checks on purpose: net session needs the Server service,
rem fsutil does not, so a hardened machine with that service stopped still
rem recognises an elevated shell instead of asking for elevation forever
set "ADMIN="
net session >nul 2>&1
if not errorlevel 1 set "ADMIN=1"
if not defined ADMIN (
    fsutil dirty query %SystemDrive% >nul 2>&1
    if not errorlevel 1 set "ADMIN=1"
)
if defined ADMIN goto :elevated

echo Administrator rights are required to remove a service.
echo Asking Windows for elevation, a second window will open.
> "%MARK%" echo 1
if "%~1"=="" (
    powershell -NoProfile -Command "Start-Process -FilePath '%~f0' -Verb RunAs"
) else (
    powershell -NoProfile -Command "Start-Process -FilePath '%~f0' -ArgumentList '%*' -Verb RunAs"
)
exit /b 0

:elevated
rem keep the window open when this script opened it by asking for elevation
set "PAUSE_AT_END="
if exist "%MARK%" (
    set "PAUSE_AT_END=1"
    del "%MARK%" >nul 2>&1
)

if not exist "%BIN%" (
    echo %SCRIPT_NAME%: not found "%BIN%" 1>&2
    set "RESULT=1"
    goto :done
)

rem without any option ask once, that is what a double click runs
if not "%~1"=="" goto :remove

echo Removing the Aella Server service from this machine.
echo   binary   : %BIN%
echo   pid file : %PID%
echo.
echo The config file, the logs, the data directory and the pid file are kept.
set /p "ANSWER=Continue? [Y/N] "
if /i not "%ANSWER%"=="Y" goto :cancelled

:remove
"%BIN%" service uninstall %*
if errorlevel 1 goto :failed

echo.
echo Service removed. The files under %basedir% were left alone, so the same
echo installation can be registered again later with install.bat.
set "RESULT=0"
goto :done

:cancelled
echo.
echo Nothing was removed.
set "RESULT=1"
goto :done

:failed
echo.
echo Service was not removed. Check the message above: it is normal when the
echo service is not installed or when the name is wrong. Then look at:
echo   "%BIN%" service status
set "RESULT=1"

:done
if defined PAUSE_AT_END pause
exit /b %RESULT%