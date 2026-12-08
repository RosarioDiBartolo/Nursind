@echo off
if defined VIRTUAL_ENV (
    "%VIRTUAL_ENV%\Scripts\python.exe" "%~dp0src\scripts\nursind.py" %*
) else (
    python "%~dp0src\scripts\nursind.py" %*
)
exit /b %errorlevel%

