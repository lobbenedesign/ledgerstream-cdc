@echo off
REM LedgerStream CDC — Launcher Windows (doppio click, nessun comando manuale)
REM by Lobbene Giuseppe Design — Copyright (c) 2025. All rights reserved.
setlocal
cd /d "%~dp0"

set APP_NAME=LedgerStream CDC
set VENV_DIR=venv

echo =============================================
echo  %APP_NAME% - avvio in corso...
echo  by Lobbene Giuseppe Design - (c) 2025
echo =============================================
echo.

where python >nul 2>nul
if errorlevel 1 (
    echo ERRORE: Python non trovato sul sistema.
    echo Installa Python 3.10+ da https://www.python.org/downloads/ e riprova.
    echo IMPORTANTE: durante l'installazione spunta "Add python.exe to PATH".
    pause
    exit /b 1
)

if not exist "%VENV_DIR%\Scripts\python.exe" (
    echo Prima esecuzione: creazione ambiente Python isolato...
    python -m venv "%VENV_DIR%"
) else (
    "%VENV_DIR%\Scripts\python.exe" -c "" >nul 2>nul
    if errorlevel 1 (
        REM A venv's launcher scripts hardcode the absolute path to this
        REM interpreter at creation time. If the project folder was ever
        REM renamed or moved after the venv was created, that path no longer
        REM exists and every entry point breaks - rebuild instead of reusing it.
        echo Ambiente Python esistente non valido ^(probabile spostamento/rinomina della cartella^): ricreazione...
        rmdir /s /q "%VENV_DIR%"
        python -m venv "%VENV_DIR%"
    )
)

set VENV_PY=%VENV_DIR%\Scripts\python.exe
set MARKER=%VENV_DIR%\.requirements_installed

if not exist "%MARKER%" (
    echo Installazione/aggiornamento dipendenze ^(solo alla prima esecuzione, alcuni minuti^)...
    "%VENV_PY%" -m pip install --quiet --upgrade pip
    "%VENV_PY%" -m pip install --quiet -r requirements.txt
    type nul > "%MARKER%"
)

echo.
echo Avvio %APP_NAME% su http://localhost:8501 ...
echo Il browser si aprira' automaticamente tra qualche secondo.
echo Per chiudere l'app: torna su questa finestra e premi CTRL+C.
echo.

"%VENV_PY%" -m streamlit run dashboard.py --server.headless false

pause
