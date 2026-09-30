@echo off
title Freeming Toad Launcher
cd /d "%~dp0"

if not exist app.py (
    echo Could not find app.py in this folder.
    echo Make sure start.bat is saved in the same folder as app.py, then try again.
    echo.
    pause
    exit /b
)

echo Starting the Freeming Toad server in a new window...
start "Freeming Toad Server - close this window to stop" cmd /k python app.py

echo Waiting a couple seconds for it to start up...
timeout /t 2 /nobreak >nul

echo Opening in your browser...
start "" http://127.0.0.1:5050

echo.
echo Done. Freeming Toad is running in the other window titled
echo "Freeming Toad Server" - leave that open while you use the tool,
echo and close it (or press Ctrl+C inside it) whenever you're finished.
echo.
echo This window can be closed now.
pause
