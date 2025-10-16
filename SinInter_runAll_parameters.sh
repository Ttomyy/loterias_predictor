#!/usr/bin/env bash
set -euo pipefail

# run_all.sh - Ejecuta pipeline completo: ETL, features, train/predict sklearn, train/predict keras
# Uso (interactivo): ./run_all.sh
# Uso (no interactivo): ./run_all.sh --epochs 50 --batch-size 32 --window-k 6 --n_simul 1000 --yes
# También puedes exportar variables de entorno: EPOCHS=30 ./run_all.sh
# Puedes indicar juego: --juego primitiva  (útil para schedulers)

# Nos situamos en la raíz del repo (donde está este script)
cd "$(dirname "$0")"

# -----------------------
# Defaults (ajustables)
# -----------------------
DEFAULT_EPOCHS=50
DEFAULT_BATCH_SIZE=32
DEFAULT_WINDOW_K=6      # valor por defecto
DEFAULT_N_SIMUL=0       # 0 = no generar muestras sintéticas por defecto
DEFAULT_TOP_K=6         # para predict_keras
DEFAULT_N_ESTIMATORS=300  # para train_sklearn
DEFAULT_N_JOBS=-1        # para train_sklearn
DEFAULT_SEED=49          # para reproducibilidad

# -----------------------
# Variables que pueden venir por CLI
# -----------------------
EPOCHS=""
BATCH_SIZE=""
WINDOW_K=""
N_SIMUL=""
TOP_K=""
N_ESTIMATORS=""
N_JOBS=""
SEED=""
JUEGO=""

NONINTERACTIVE=0
FORCE_INTERACTIVE=0

# -----------------------
# Parse CLI args simples
# -----------------------
while [[ $# -gt 0 ]]; do
  case "$1" in
    --epochs)        EPOCHS="$2"; shift 2;;
    --batch-size)    BATCH_SIZE="$2"; shift 2;;
    --window-k)      WINDOW_K="$2"; shift 2;;
    --n_simul)       N_SIMUL="$2"; shift 2;;
    --top-k)         TOP_K="$2"; shift 2;;
    --n_estimators)  N_ESTIMATORS="$2"; shift 2;;
    --n_jobs)        N_JOBS="$2"; shift 2;;
    --seed)          SEED="$2"; shift 2;;
    --juego)         JUEGO="$2"; shift 2;;    # primitiva | bonoloto
    --yes|-y)        NONINTERACTIVE=1; shift ;;
    --non-interactive) NONINTERACTIVE=1; shift ;;
    --interactive)   FORCE_INTERACTIVE=1; shift ;;
    --help|-h)
      cat <<'USAGE'
Uso: ./run_all.sh [opciones]

Opciones:
  --epochs N            Número de epochs para train_keras (default: 50)
  --batch-size N        Batch size para train_keras (default: 32)
  --window-k N          WINDOW_K (ventana temporal) (default: 6)
  --n_simul N           Nº simulaciones sintéticas (default: 0)
  --top-k N             TOP-K para predict_keras (default: 6)
  --n_estimators N      n_estimators para RandomForest (default: 300)
  --n_jobs N            n_jobs para RandomForest (default: -1 -> todos)
  --seed N              seed para reproducibilidad (default: 49)
  --juego <primitiva|bonoloto>  Indica el juego a procesar (default: primitiva)
  --yes, --non-interactive, -y  Ejecuta sin interacción usando valores por defecto
  --interactive         Fuerza modo interactivo (aunque no haya TTY)
  --help, -h            Muestra esta ayuda
USAGE
      exit 0;;
    *)
      echo "Parámetro desconocido: $1"
      exit 1;;
  esac
done

# -----------------------
# Detectar si hay TTY; si no, asumimos ejecución por scheduler -> noninteractive
# -----------------------
if [ "${FORCE_INTERACTIVE}" -eq 0 ]; then
  if [ ! -t 0 ]; then
    NONINTERACTIVE=1
  fi
fi

# -----------------------
# Si hay variables de entorno ya definidas en el entorno del proceso, respetarlas.
# Si CLI no las define, quedarán vacías y más abajo se aplican defaults.
# -----------------------
# Ya definidas arriba: EPOCHS, BATCH_SIZE, WINDOW_K, N_SIMUL, TOP_K, N_ESTIMATORS, N_JOBS, SEED, JUEGO

# En modo interactivo: preguntar sólo si NONINTERACTIVE == 0
if [ "$NONINTERACTIVE" -eq 0 ]; then
  # Pedir valores interactivos (mostrando defaults)
  read -r -p "Epochs para train Keras [${EPOCHS:-$DEFAULT_EPOCHS}]: " input
  EPOCHS="${EPOCHS:-$input}"
  EPOCHS="${EPOCHS:-$DEFAULT_EPOCHS}"

  read -r -p "Batch size para train Keras [${BATCH_SIZE:-$DEFAULT_BATCH_SIZE}]: " input
  BATCH_SIZE="${BATCH_SIZE:-$input}"
  BATCH_SIZE="${BATCH_SIZE:-$DEFAULT_BATCH_SIZE}"

  read -r -p "Window K (WINDOW_K) [${WINDOW_K:-$DEFAULT_WINDOW_K}]: " input
  WINDOW_K="${WINDOW_K:-$input}"
  WINDOW_K="${WINDOW_K:-$DEFAULT_WINDOW_K}"

  read -r -p "Nº simulaciones sintéticas (n_simul) [${N_SIMUL:-$DEFAULT_N_SIMUL}]: " input
  N_SIMUL="${N_SIMUL:-$input}"
  N_SIMUL="${N_SIMUL:-$DEFAULT_N_SIMUL}"

  read -r -p "Nº TOP_k (top-k) [${TOP_K:-$DEFAULT_TOP_K}]: " input
  TOP_K="${TOP_K:-$input}"
  TOP_K="${TOP_K:-$DEFAULT_TOP_K}"

  read -r -p "Nº estimators para RandomForest (n_estimators) [${N_ESTIMATORS:-$DEFAULT_N_ESTIMATORS}]: " input
  N_ESTIMATORS="${N_ESTIMATORS:-$input}"
  N_ESTIMATORS="${N_ESTIMATORS:-$DEFAULT_N_ESTIMATORS}"

  read -r -p "Nº jobs para RandomForest (n_jobs) [${N_JOBS:-$DEFAULT_N_JOBS}]: " input
  N_JOBS="${N_JOBS:-$input}"
  N_JOBS="${N_JOBS:-$DEFAULT_N_JOBS}"

  read -r -p "Random seed (seed) [${SEED:-$DEFAULT_SEED}]: " input
  SEED="${SEED:-$input}"
  SEED="${SEED:-$DEFAULT_SEED}"

  # Juego: si no pasado por CLI, preguntar (interactive)
  if [ -z "$JUEGO" ]; then
    echo "Selecciona el juego a procesar:"
    echo "  1) primitiva"
    echo "  2) bonoloto"
    read -r -p "Elige (1/2) [1]: " choice
    choice="${choice:-1}"
    case "$choice" in
      1) JUEGO="primitiva"; WHICH="1";;
      2) JUEGO="bonoloto"; WHICH="2";;
      *) JUEGO="primitiva"; WHICH="1";;
    esac
  else
    # Si JUEGO fue pasada por CLI, mapear a WHICH
    case "$JUEGO" in
      primitiva) WHICH="1" ;;
      bonoloto)  WHICH="2" ;;
      *) JUEGO="primitiva"; WHICH="1" ;;
    esac
  fi

else
  # No interactivo -> asignar defaults si están vacíos
  EPOCHS="${EPOCHS:-$DEFAULT_EPOCHS}"
  BATCH_SIZE="${BATCH_SIZE:-$DEFAULT_BATCH_SIZE}"
  WINDOW_K="${WINDOW_K:-$DEFAULT_WINDOW_K}"
  N_SIMUL="${N_SIMUL:-$DEFAULT_N_SIMUL}"
  TOP_K="${TOP_K:-$DEFAULT_TOP_K}"
  N_ESTIMATORS="${N_ESTIMATORS:-$DEFAULT_N_ESTIMATORS}"
  N_JOBS="${N_JOBS:-$DEFAULT_N_JOBS}"
  SEED="${SEED:-$DEFAULT_SEED}"

  # Juego predeterminado: primitiva (si quieres, puedes pasar --juego bonoloto)
  if [ -z "$JUEGO" ]; then
    JUEGO="primitiva"
    WHICH="1"
  else
    case "$JUEGO" in
      primitiva) WHICH="1" ;;
      bonoloto)  WHICH="2" ;;
      *) JUEGO="primitiva"; WHICH="1" ;;
    esac
  fi
fi

# -------------------------
# Validaciones básicas (enteros)
# -------------------------
re_is_integer='^[0-9]+$'
if ! [[ "$EPOCHS" =~ $re_is_integer ]]; then echo "ERROR: epochs debe ser entero: $EPOCHS"; exit 1; fi
if ! [[ "$BATCH_SIZE" =~ $re_is_integer ]]; then echo "ERROR: batch-size debe ser entero: $BATCH_SIZE"; exit 1; fi
if ! [[ "$WINDOW_K" =~ $re_is_integer ]]; then echo "ERROR: window-k debe ser entero: $WINDOW_K"; exit 1; fi
if ! [[ "$N_SIMUL" =~ $re_is_integer ]]; then echo "ERROR: n_simul debe ser entero (usa 0 si no quieres simulaciones): $N_SIMUL"; exit 1; fi
if ! [[ "$TOP_K" =~ $re_is_integer ]]; then echo "ERROR: top-k debe ser entero: $TOP_K"; exit 1; fi
if ! [[ "$N_ESTIMATORS" =~ $re_is_integer ]]; then echo "ERROR: n_estimators debe ser entero: $N_ESTIMATORS"; exit 1; fi
if ! [[ "$N_JOBS" =~ $re_is_integer || "$N_JOBS" == "-1" ]]; then echo "ERROR: n_jobs debe ser entero (usa -1 para todos los cores): $N_JOBS"; exit 1; fi
if ! [[ "$SEED" =~ $re_is_integer ]]; then echo "ERROR: seed debe ser entero: $SEED"; exit 1; fi

# Mostrar parámetros (si hay TTY o estamos en modo interactivo)
if [ "$NONINTERACTIVE" -eq 0 ]; then
  echo "Parámetros que se usarán:"
  echo "  epochs       = $EPOCHS"
  echo "  batch_size   = $BATCH_SIZE"
  echo "  window_k     = $WINDOW_K"
  echo "  n_simul      = $N_SIMUL"
  echo "  top-k        = $TOP_K"
  echo "  n_estimators = $N_ESTIMATORS"
  echo "  n_jobs       = $N_JOBS"
  echo "  seed         = $SEED"
  echo
  echo "Juego seleccionado: $JUEGO (WHICH=$WHICH)"
  echo
fi

# -------------------------
# Paths y ficheros
# -------------------------
PROJECT_DIR="$(pwd)"
PRED_FILE="predicciones"   # fichero solicitado (sin extensión)
INFO_FILE="data/infocompare.txt"

mkdir -p data

# Crear fichero de predicciones con cabecera si no existe
if [ ! -f "$PRED_FILE" ]; then
  printf '%s\n' '"prediccion","fecha_predecida","algoritmo","juego"' > "$PRED_FILE"
fi
# asegurar fichero info
printf 'Informe de comparaciones\n' > "$INFO_FILE"

# -------------------------
# Pipeline
# -------------------------
echo "=== Iniciando pipeline completo ==="

# 0) Scraper (si se desea) - no fail
python -m src.scraper_mongo --which "$WHICH" --save --name "${JUEGO}" || true

echo "[1/8] Ejecutando ETL (extraer desde Mongo y generar CSV)..."
#python -m src.etl --which "$WHICH" --prefix "$JUEGO"  --to-mongo

echo "[2/8] Generando features a partir del CSV procesado..."
python -m src.features --prefix "$JUEGO"
python -m src.utils_ml || true

echo "[3/8] Entrenando modelo SKLearn..."
python -m src.train_sklearn --window-k "$WINDOW_K" --n_simul "$N_SIMUL" --n_estimators "$N_ESTIMATORS" --n-jobs "$N_JOBS"

echo "[4/8] Ejecutando predicción SKLearn (se añadirá al fichero de predicciones)..."
python -m src.predict_sklearn --window-k "$WINDOW_K"

echo "[5/8] Entrenando modelo Keras (LSTM) con MonteCarlo augmentation..."
python -m src.montecarlo_train --epochs "$EPOCHS" --batch-size "$BATCH_SIZE" --window-k "$WINDOW_K" --n_simul "$N_SIMUL"

echo "[6/8] Ejecutando predicción Keras (se añadirá al fichero de predicciones)..."
python -m src.predict_keras --window-k "$WINDOW_K" --top-k "$TOP_K"

echo
echo "[7/8] (Opcional) Comparación/estadísticas adicionales:"
# python -m src.compare_results

echo "[8/8] Resumen: últimas líneas del fichero de predicciones:"
tail -n 10 "$PRED_FILE" || true

echo "[9/8] Enviando email con la última predicción generada (si está configurado):"
python -m src.send_email --prefix "$JUEGO" || true

echo "=== Pipeline completo finalizado ==="
