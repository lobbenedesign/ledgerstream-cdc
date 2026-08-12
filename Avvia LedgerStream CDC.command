#!/bin/bash
# LedgerStream CDC — Launcher macOS (doppio click, nessun comando manuale)
# by Lobbene Giuseppe Design — Copyright (c) 2025. All rights reserved.
set -e
cd "$(dirname "$0")"

APP_NAME="LedgerStream CDC"
VENV_DIR="venv"

echo "============================================="
echo " ${APP_NAME} — avvio in corso..."
echo " by Lobbene Giuseppe Design — © 2025"
echo "============================================="
echo ""

PYTHON_BIN=""
for candidate in python3 python; do
    if command -v "$candidate" >/dev/null 2>&1; then
        PYTHON_BIN="$candidate"
        break
    fi
done

if [ -z "$PYTHON_BIN" ]; then
    echo "ERRORE: Python 3 non trovato sul sistema."
    echo "Installa Python 3.10+ da https://www.python.org/downloads/ e riprova."
    read -n 1 -s -r -p "Premi un tasto per chiudere..."
    exit 1
fi

if [ ! -x "$VENV_DIR/bin/python" ]; then
    echo "Prima esecuzione: creazione ambiente Python isolato..."
    "$PYTHON_BIN" -m venv "$VENV_DIR"
elif ! "$VENV_DIR/bin/python" -c "" >/dev/null 2>&1; then
    # A venv's launcher scripts (streamlit, pip, ...) hardcode the absolute
    # path to this interpreter at creation time. If the project folder was
    # ever renamed or moved after the venv was created, that path no longer
    # exists and every entry point breaks with "No such file or directory" —
    # silently reusing it here would just reproduce that failure. Rebuild it.
    echo "Ambiente Python esistente non valido (probabile spostamento/rinomina della cartella): ricreazione..."
    rm -rf "$VENV_DIR"
    "$PYTHON_BIN" -m venv "$VENV_DIR"
fi

VENV_PY="$VENV_DIR/bin/python"
MARKER="$VENV_DIR/.requirements_installed"

if [ ! -f "$MARKER" ] || [ "requirements.txt" -nt "$MARKER" ]; then
    echo "Installazione/aggiornamento dipendenze (solo alla prima esecuzione, alcuni minuti)..."
    "$VENV_PY" -m pip install --quiet --upgrade pip
    "$VENV_PY" -m pip install --quiet -r requirements.txt
    touch "$MARKER"
fi

echo ""
echo "Avvio ${APP_NAME} su http://localhost:8501 ..."
echo "Il browser si aprirà automaticamente tra qualche secondo."
echo "Per chiudere l'app: torna su questa finestra e premi CTRL+C."
echo ""

"$VENV_PY" -m streamlit run dashboard.py --server.headless false
