# src/predict_keras.py
import os
import numpy as np
from tensorflow import keras
try:
    # cuando se ejecuta como paquete (python -m src.predict_keras)
    from src.utils_ml import load_processed_df, df_to_numeros_list, make_onehot_draw
except Exception:
    from utils_ml import load_processed_df, df_to_numeros_list, make_onehot_draw
try:
    from src.compara_resultados import compare_with_last
except Exception:
    from compara_resultados import compare_with_last

import json
import csv
from datetime import datetime
import argparse

try:
    from zoneinfo import ZoneInfo  # Python 3.9+
except Exception:
    ZoneInfo = None

MODEL_KERAS_FILE = os.path.join(os.path.dirname(__file__), '..', 'models', 'keras_lstm.keras')
MODEL_TF_DIR = os.path.join(os.path.dirname(__file__), '..', 'models', 'keras_lstm_tf')
MODEL_H5 = os.path.join(os.path.dirname(__file__), '..', 'models', 'keras_lstm.h5')

# defaults
WINDOW_K = 6
NUM_MAX = 49
PRED_FILE = os.path.join(os.path.dirname(__file__), '..', 'data', 'predicciones.csv')


def _today_madrid_iso():
    try:
        if ZoneInfo is not None:
            return datetime.now(ZoneInfo("Europe/Madrid")).date().isoformat()
    except Exception:
        pass
    return datetime.now().date().isoformat()


def append_prediction(prediction, fecha_predecida, algoritmo, juego=None, path=PRED_FILE):
    if juego is None:
        juego = os.environ.get("JUEGO", "primitiva")
    row = [json.dumps(prediction, ensure_ascii=False), fecha_predecida, algoritmo, juego]
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, quoting=csv.QUOTE_MINIMAL)
        writer.writerow(row)


def build_last_sequence(window_k):
    df = load_processed_df()
    nums = df_to_numeros_list(df)
    if len(nums) < window_k:
        raise RuntimeError(f"No hay suficientes draws procesados ({len(nums)}) para crear una secuencia de window_k={window_k}.")
    last = nums[-window_k:]
    seq = [make_onehot_draw(draw) for draw in last]
    return np.stack(seq, axis=0).reshape(1, window_k, NUM_MAX)


def _load_model_pref(preferred_window_k: int | None = None):
    """
    Intenta cargar modelo:
      1) .keras (Keras v3 native)
      2) .h5 (legacy)
      3) SavedModel dir: intentar keras.models.load_model(); si falla, intentar TFSMLayer wrapper
    Devuelve (model, inferred_window_k_or_None)
    """
    # 1) try .keras
    if os.path.exists(MODEL_KERAS_FILE):
        try:
            m = keras.models.load_model(MODEL_KERAS_FILE)
            print("[predict_keras] cargado .keras:", MODEL_KERAS_FILE)
            # infer window_k si es posible
            ishape = m.input_shape
            if ishape and len(ishape) >= 3:
                return m, int(ishape[1])
            return m, None
        except Exception as e:
            print("[predict_keras] fallo cargando .keras:", e)

    # 2) try .h5
    if os.path.exists(MODEL_H5):
        try:
            m = keras.models.load_model(MODEL_H5)
            print("[predict_keras] cargado .h5:", MODEL_H5)
            ishape = m.input_shape
            if ishape and len(ishape) >= 3:
                return m, int(ishape[1])
            return m, None
        except Exception as e:
            print("[predict_keras] fallo cargando .h5:", e)

    # 3) try SavedModel dir
    if os.path.isdir(MODEL_TF_DIR):
        try:
            # primera opción: load_model (a veces funciona)
            m = keras.models.load_model(MODEL_TF_DIR)
            print("[predict_keras] cargado SavedModel con load_model():", MODEL_TF_DIR)
            ishape = m.input_shape
            if ishape and len(ishape) >= 3:
                return m, int(ishape[1])
            return m, None
        except Exception as e:
            print("[predict_keras] fallo cargando SavedModel con load_model():", e)
            # intentar TFSMLayer fallback (Keras 3 suggestion)
            try:
                # keras.layers.TFSMLayer envuelve SavedModel como capa Keras
                layer_cls = getattr(keras.layers, "TFSMLayer", None)
                if layer_cls is None:
                    raise RuntimeError("TFSMLayer no disponible en esta versión de Keras/TensorFlow.")
                # necesitamos una window_k para crear el Input; preferimos el proporcionado o el default
                wk = preferred_window_k if preferred_window_k is not None else WINDOW_K
                inp = keras.Input(shape=(wk, NUM_MAX), dtype="float32")
                tfs_layer = layer_cls(MODEL_TF_DIR)
                out = tfs_layer(inp)
                model = keras.Model(inputs=inp, outputs=out)
                print("[predict_keras] creado wrapper TFSMLayer para SavedModel usando window_k:", wk)
                return model, wk
            except Exception as e2:
                print("[predict_keras] No se pudo envolver SavedModel con TFSMLayer:", e2)

    raise FileNotFoundError("No se encontró o no se pudo cargar ningún modelo (.keras/.h5/.tf). Entrena primero y guarda .keras si es posible.")


def predict_next(top_k=6, window_k_arg: int | None = None):
    # cargar modelo (si TFSMLayer fallback necesita window_k, se la pasamos)
    model, model_window_k = _load_model_pref(preferred_window_k=window_k_arg)

    # si el modelo nos indica un window_k, úsalo; si no, usa argumento o default
    if model_window_k is not None:
        window_k = model_window_k
    else:
        window_k = window_k_arg if window_k_arg is not None else WINDOW_K

    # construir secuencia según window_k requerido por el modelo
    X = build_last_sequence(window_k)
    # seguridad: verificar que X.shape[1] coincide con model.input_shape[1] si available
    ishape = model.input_shape
    if ishape and len(ishape) >= 3:
        expected = int(ishape[1])
        if X.shape[1] != expected:
            raise RuntimeError(f"Mismatch entre la secuencia construida (window_k={X.shape[1]}) y el modelo (espera {expected}). Usa --window-k {expected} o reentrena el modelo con WINDOW_K={X.shape[1]}.")

    probs = model.predict(X)[0]
    idx = np.argsort(probs)[::-1][:top_k] + 1
    return idx.tolist()


def main():
    parser = argparse.ArgumentParser(description="Predict next using Keras LSTM (auto-detect model window_k).")
    parser.add_argument("--top-k", type=int, default=6, help="Cuántos números sugerir (por defecto 6)")
    parser.add_argument("--window-k", type=int, default=None, dest="window_k", help="Forzar WINDOW_K si el modelo es un SavedModel que necesita wrapper.")
    args = parser.parse_args()

    preds = predict_next(top_k=args.top_k, window_k_arg=args.window_k)
    print("Keras sugerencia:", preds)

    juego_env = os.environ.get("JUEGO", "primitiva")
    # guardar + comparar
    fecha = _today_madrid_iso()
    append_prediction(preds, fecha, "keras", juego=juego_env)
    try:
        compare_with_last(algorithm="keras", juego=juego_env)
    except Exception as e:
        print("Warning: compare_with_last falló:", e)


if __name__ == "__main__":
    main()
