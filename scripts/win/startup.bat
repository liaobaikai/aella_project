@echo off
rem ===========================================================================
rem  startup.bat - Aella server startup wrapper
rem  Ported from the POSIX shell version.  UPDATE=2025-10-28  VERSION=1.0.1
rem  Log lines match the shell version, with real milliseconds instead of the
rem  hard coded .000, and a carriage return that keeps the start line animated
rem  on a single row.
rem  Keep this file pure ASCII: non-ASCII comments in a .bat are read with the
rem  console code page and can break the parser on a CP936 system.
rem ===========================================================================
setlocal EnableExtensions

set "UPDATE=2025-10-28"
set "VERSION=1.0.1"
set "SCRIPT_NAME=%~nx0"
set "SCRIPT_HOME=%~dp0"
if "%SCRIPT_HOME:~-1%"=="\" set "SCRIPT_HOME=%SCRIPT_HOME:~0,-1%"

rem basedir defaults to the parent directory of the script directory
if not defined basedir for %%i in ("%SCRIPT_HOME%\..") do set "basedir=%%~fi"
if defined basedir if "%basedir:~-1%"=="\" set "basedir=%basedir:~0,-1%"

set "BIN=%basedir%\bin\aella.exe"
set "AELLA_CONFIG_FILE=%basedir%\conf\aella.toml"
set "AELLA_LOG4RS_FILE=%basedir%\conf\log4rs.toml"
set "AELLA_PID_FILE=%basedir%\var\aella.pid"

rem log file name: aella.err, also when the binary is called aella.exe
for %%f in ("%BIN%") do set "BIN_BASE=%%~nf"
set "NOHUP_OUTFILE=%basedir%\logs\%BIN_BASE%.err"
for %%f in ("%NOHUP_OUTFILE%") do set "LOG_DIR=%%~dpf"
if "%LOG_DIR:~-1%"=="\" set "LOG_DIR=%LOG_DIR:~0,-1%"

rem how to launch the daemon: /b keeps it attached to this console, /min gives
rem it its own minimized window that survives closing this one
set "START_FLAGS=/b"

rem --- version banner --------------------------------------------------------
if not exist "%BIN%" goto :bin_missing

set "TMPFILE=%TEMP%\aella_version_%RANDOM%.txt"
<nul set /p "=Welcome to the " > "%TMPFILE%"
"%BIN%" version >> "%TMPFILE%" 2>&1
if errorlevel 1 goto :version_failed

type "%TMPFILE%"
if exist "%TMPFILE%" del "%TMPFILE%" >nul 2>&1

echo Using basedir:               %basedir%
echo Using AELLA_CONFIG_FILE:     %AELLA_CONFIG_FILE%
echo Using AELLA_LOG4RS_FILE:     %AELLA_LOG4RS_FILE%
echo Using AELLA_PID_FILE:        %AELLA_PID_FILE%
echo.

rem --- log directory ---------------------------------------------------------
if not exist "%LOG_DIR%" mkdir "%LOG_DIR%" 2>nul
if not exist "%LOG_DIR%" goto :logdir_failed

rem rotate a previous log that has content in it
set "ROTATE="
if exist "%NOHUP_OUTFILE%" for %%A in ("%NOHUP_OUTFILE%") do if %%~zA GTR 0 set "ROTATE=1"
if not defined ROTATE goto :after_rotate

call :now_stamp
move /y "%NOHUP_OUTFILE%" "%NOHUP_OUTFILE%_%STAMP%" >nul 2>&1
if errorlevel 1 goto :rotate_failed

:after_rotate
rem --- status before the prelude ---------------------------------------------
"%BIN%" status >nul 2>&1
set "AELLA_STATUS=%ERRORLEVEL%"

rem --- prelude: an existing pid file -----------------------------------------
call :prelude
if errorlevel 1 exit /b 1

rem --- start loop ------------------------------------------------------------
set "START_FLAG=0"
set "SPIN=0"

:loop
"%BIN%" status >nul 2>&1
set "CODE=%ERRORLEVEL%"

rem 0 is running, 2 is hung, 127 is not running
if "%CODE%"=="0" goto :already_running
if "%CODE%"=="127" goto :try_start

rem hung or unknown: wait one second and check again
ping -n 2 127.0.0.1 >nul 2>&1
goto :loop

:try_start
set /a START_FLAG+=1

rem a log with content means the daemon wrote an error and died
if exist "%NOHUP_OUTFILE%" for %%A in ("%NOHUP_OUTFILE%") do if %%~zA GTR 0 goto :daemon_failed

call :now
set "FRAME=\"
if %SPIN%==1 set "FRAME=|"
if %SPIN%==2 set "FRAME=/"
if %SPIN%==3 set "FRAME=-"
set /a SPIN+=1
if %SPIN% GEQ 4 set "SPIN=0"

rem same as printf "\r%s  INFO %s Aella Server starting %s", no line feed
set "AELLA_MSG=%TS%  INFO %SCRIPT_NAME% Aella Server starting %FRAME%"
powershell -NoProfile -Command "[Console]::Write([string][char]13 + $env:AELLA_MSG)"

if %START_FLAG% GTR 1 goto :wait

start "" %START_FLAGS% cmd /c ""%BIN%" start 1>"%NOHUP_OUTFILE%" 2>&1"

:wait
ping -n 2 127.0.0.1 >nul 2>&1
goto :loop

:already_running
if %START_FLAG% GTR 0 goto :started_by_us

call :now
set "PID="
for /f "usebackq delims=" %%p in (`powershell -NoProfile -Command "Get-Content -LiteralPath '%AELLA_PID_FILE%' -TotalCount 1 -ErrorAction SilentlyContinue"`) do if not defined PID set "PID=%%p"

set "STATE=UNKNOWN"
set "SHOWPID="
if "%CODE%"=="0" set "STATE=Running"
if "%CODE%"=="0" set "SHOWPID=1"
if "%CODE%"=="2" set "STATE=Died"
if "%CODE%"=="2" set "SHOWPID=1"
if "%CODE%"=="1" set "STATE=Not-Running"
if "%CODE%"=="127" set "STATE=Not-Running"

set "LINE=%TS%  INFO %SCRIPT_NAME% Aella Server status is %STATE%"
if defined SHOWPID if defined PID set "LINE=%LINE% [pid %PID%, exit code %CODE%]"
if defined SHOWPID if not defined PID set "LINE=%LINE% [pid unknown, exit code %CODE%]"
echo %LINE%.
exit /b 0

:started_by_us
call :now
set "PID="
for /f "usebackq delims=" %%p in (`powershell -NoProfile -Command "Get-Content -LiteralPath '%AELLA_PID_FILE%' -TotalCount 1 -ErrorAction SilentlyContinue"`) do if not defined PID set "PID=%%p"
rem same as printf "\r%s  INFO %s Aella Server started with PID %s.\n"
set "AELLA_MSG=%TS%  INFO %SCRIPT_NAME% Aella Server started with PID %PID%."
powershell -NoProfile -Command "[Console]::WriteLine([string][char]13 + $env:AELLA_MSG)"
exit /b 0

:bin_missing
echo %SCRIPT_NAME%: not found "%BIN%" 1>&2
exit /b 1

:version_failed
type "%TMPFILE%" 2>nul
if exist "%TMPFILE%" del "%TMPFILE%" >nul 2>&1
echo %SCRIPT_NAME%: could not run "%BIN% version" 1>&2
exit /b 1

:logdir_failed
echo %SCRIPT_NAME%: could not create log directory "%LOG_DIR%" 1>&2
exit /b 1

:rotate_failed
echo %SCRIPT_NAME%: could not rotate "%NOHUP_OUTFILE%" 1>&2
exit /b 1

:daemon_failed
type "%NOHUP_OUTFILE%"
exit /b 1

rem --- subroutines -----------------------------------------------------------

:prelude
if not exist "%AELLA_PID_FILE%" exit /b 0

for %%A in ("%AELLA_PID_FILE%") do if %%~zA EQU 0 goto :prelude_empty

echo Existing PID file found during start.
set "PID="
for /f "usebackq delims=" %%p in (`powershell -NoProfile -Command "Get-Content -LiteralPath '%AELLA_PID_FILE%' -TotalCount 1 -ErrorAction SilentlyContinue"`) do if not defined PID set "PID=%%p"
if not defined PID (
    echo Unable to read PID file. Start aborted.
    exit /b 1
)

set "ALIVE="
tasklist /nh /fi "PID eq %PID%" 2>nul | findstr /r /c:"[^0-9]%PID%[^0-9]" >nul
if not errorlevel 1 set "ALIVE=1"

if not defined ALIVE goto :prelude_stale
if not "%AELLA_STATUS%"=="0" goto :prelude_stale

echo Aella appears to still be running with PID %PID%. Start aborted.
echo If the following process is not a Aella process, remove the PID file and try again:
tasklist /fi "PID eq %PID%"
exit /b 1

:prelude_stale
echo Removing/clearing stale PID file.
del /f /q "%AELLA_PID_FILE%" >nul 2>&1
if not exist "%AELLA_PID_FILE%" exit /b 0
type nul > "%AELLA_PID_FILE%" 2>nul
if not exist "%AELLA_PID_FILE%" exit /b 0
for %%A in ("%AELLA_PID_FILE%") do if %%~zA EQU 0 exit /b 0
echo Unable to remove or clear stale PID file. Start aborted.
exit /b 1

:prelude_empty
del /f /q "%AELLA_PID_FILE%" >nul 2>&1
if exist "%AELLA_PID_FILE%" (
    echo Unable to remove or write to empty PID file. Start aborted.
    exit /b 1
)
exit /b 0

:now
set "TS="
for /f "usebackq delims=" %%t in (`powershell -NoProfile -Command "Get-Date -Format 'MM dd HH:mm:ss.fff'"`) do set "TS=%%t"
if not defined TS set "TS=%date% %time%"
exit /b 0

:now_stamp
set "STAMP="
for /f "usebackq delims=" %%t in (`powershell -NoProfile -Command "Get-Date -Format 'yyyy-MM-dd_HHmmss'"`) do set "STAMP=%%t"
if not defined STAMP set "STAMP=%RANDOM%"
exit /b 0