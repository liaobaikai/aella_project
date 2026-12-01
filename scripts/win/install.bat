@echo off
rem ===========================================================================
rem  install.bat - register the Aella Server as a native Windows service
rem
rem  Put this file next to aella.exe in the bin directory and run it there.
rem  It asks for administrator rights by itself.
rem
rem    install.bat                        install as "aella", start type auto
rem    install.bat --start-type manual    do not start it when Windows boots
rem    install.bat --name aella2          register it under another name
rem    install.bat -c D:\aella\aella.toml override one of the three files
rem
rem  Everything on the command line is handed over to
rem    aella.exe service install
rem  so any option that command knows can be used here as well.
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
set "CONF=%basedir%\conf\aella.toml"
set "LOG4RS=%basedir%\conf\log4rs.toml"
set "PID=%basedir%\var\aella.pid"
set "MARK=%TEMP%\aella-install-elevated.marker"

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

echo Administrator rights are required to register a service.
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

rem the server keeps its pid file and its log in these directories
if not exist "%basedir%\var" mkdir "%basedir%\var" 2>nul
if not exist "%basedir%\logs" mkdir "%basedir%\logs" 2>nul

echo Registering the Aella Server as a Windows service.
echo.
echo   binary   : %BIN%
echo   config   : %CONF%
echo   log4rs   : %LOG4RS%
echo   pid file : %PID%
if not "%~1"=="" echo   options  : %*
echo.

"%BIN%" service install -c "%CONF%" -l "%LOG4RS%" -P "%PID%" %*
if errorlevel 1 goto :failed

echo.
echo Service installed. It starts with Windows and is restarted when it dies.
echo   start   : "%BIN%" service start
echo   status  : "%BIN%" service status
echo   stop    : "%BIN%" service stop
echo   remove  : "%BIN%" service uninstall
echo.
echo While the service is running do not start the server by hand, the pid
echo file and the listening port would clash.
set "RESULT=0"
goto :done

:failed
echo.
echo Service was not installed. Check the message above, then look at:
echo   "%BIN%" service status
echo   "%BIN%" service uninstall
set "RESULT=1"

:done
if defined PAUSE_AT_END pause
exit /b %RESULT%
