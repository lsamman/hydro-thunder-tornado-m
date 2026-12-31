@echo off
title Hydro Thunder Tornado
cd /d "%~dp0"
set "PATH=%PATH%;%ProgramFiles%\nodejs"
where node >nul 2>nul
if errorlevel 1 goto nonode
netstat -ano | findstr /c:":5189 " | findstr /i "LISTENING" >nul
if not errorlevel 1 goto open
echo.
echo   Keep this window open while you play. Close it to stop the game.
echo.
start "" /min cmd /c "ping -n 3 127.0.0.1 >nul & start http://127.0.0.1:5189"
node server.mjs --dist . --host 127.0.0.1 --port 5189
pause
exit /b 0
:open
start "" http://127.0.0.1:5189
exit /b 0
:nonode
echo.
echo   Node.js is missing on this computer. Get it from nodejs.org, then try again.
echo.
pause
exit /b 1
