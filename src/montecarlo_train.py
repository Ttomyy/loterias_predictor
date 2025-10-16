# src/train_keras.py (adaptado con MonteCarlo augmentation)
import os
import shutil
import copy
import random
import numpy as np
import tensorflow as tf
from tensorflow import keras
from tensorflow.keras import layers
import argparse
try:
    from src.utils_ml import load_processed_df, df_to_numeros_list, make_onehot_draw
except Exception:
    from utils_ml import load_processed_df, df_to_numeros_list, make_onehot_draw

MODEL_DIR = os.path.join(os.path.dirname(__file__), '..', 'models')
MODEL_KERAS_FILE = os.path.join(MODEL_DIR, 'keras_lstm.keras')
MODEL_TF_DIR = os.path.join(MODEL_DIR, 'keras_lstm_tf')

# Hyperparams
WINDOW_K = 6
NUM_MAX = 49

# Seed for reproducibility
SEED = 6
np.random.seed(SEED)
random.seed(SEED)
tf.random.set_seed(SEED)


# ------------------ helpers para augmentation ------------------
def build_sequences_from_nums(nums, window_k=WINDOW_K):
    """Como build_sequences original pero partiendo de la lista de draws 'nums'."""
    X, y = [], []
    for i in range(window_k, len(nums)):
        seq = [make_onehot_draw(draw) for draw in nums[i-window_k:i]]
        X.append(np.stack(seq, axis=0).astype(np.float32))
        label = np.zeros(NUM_MAX, dtype=np.float32)
        for n in nums[i]:
            # defensivo: ignorar si sale fuera de rango
            if 1 <= n <= NUM_MAX:
                label[n-1] = 1.0
        y.append(label)
    if not X:
        return np.array([]), np.array([])
    return np.stack(X, axis=0), np.stack(y, axis=0)


def empirical_freq(nums):
    """Devuelve lista de frecuencias (1..NUM_MAX) normalizada para sampling."""
    flat = [n for row in nums for n in row]
    counts = np.zeros(NUM_MAX, dtype=float)
    for v in flat:
        if 1 <= v <= NUM_MAX:
            counts[v-1] += 1.0
    # avoid zeros => add tiny eps
    counts = counts + 1e-6
    probs = counts / counts.sum()
    return probs


def perturb_draw(draw, rng, p_swap=0.15, p_replace=0.2, freq_probs=None):
    """
    Perturba un draw (lista de ints) devolviendo otro draw válido sin duplicados.
    p_swap: probabilidad de swap entre dos elementos del draw.
    p_replace: probabilidad de reemplazar un elemento por sampling.
    freq_probs: array (len NUM_MAX) con probabilidad empírica para reemplazo.
    """
    # trabajar con lista mutable
    new = list(draw)
    # Swap
    if len(new) >= 2 and rng.random() < p_swap:
        i, j = rng.choice(len(new), size=2, replace=False)
        new[i], new[j] = new[j], new[i]

    # Replace: elegir un índice y reemplazar por sampling (empírico o aleatorio)
    if rng.random() < p_replace:
        idx = int(rng.integers(0, len(new)))
        # candidate pool: 1..NUM_MAX excluding existing numbers
        existing = set(new)
        # sample from empirical distribution if given, else uniform
        if freq_probs is not None:
            # sample until we get a value not in existing
            attempts = 0
            while True:
                cand = int(rng.choice(np.arange(1, NUM_MAX+1), p=freq_probs))
                attempts += 1
                if cand not in existing or attempts > 20:
                    break
        else:
            cand = int(rng.integers(1, NUM_MAX+1))
            attempts = 0
            while cand in existing and attempts < 50:
                cand = int(rng.integers(1, NUM_MAX+1))
                attempts += 1
        # replace index
        new[idx] = int(cand)

    # ensure uniqueness: if duplicates exist, fill missing numbers randomly
    # convert to set and then if length < required, sample missing
    unique = []
    for v in new:
        if v not in unique:
            unique.append(v)
    while len(unique) < len(new):
        # add random number not already present
        cand = int(rng.integers(1, NUM_MAX+1))
        if cand not in unique:
            unique.append(cand)
    # we keep order as is but truncated/padded; finally return list
    return unique


def montecarlo_augment(nums, n_samples, window_k=WINDOW_K,
                       p_swap=0.15, p_replace=0.2, seed=None):
    """
    Genera n_samples sintéticos (X_aug, y_aug) a partir de la lista de draws 'nums'.
    - nums: lista de draws (cada draw lista de ints)
    - n_samples: número total de muestras sintéticas a producir
    Returns: X_aug (n_samples, window_k, NUM_MAX), y_aug (n_samples, NUM_MAX)
    """
    if seed is None:
        rng = np.random.default_rng()
    else:
        rng = np.random.default_rng(seed)

    probs = empirical_freq(nums)

    Xs = []
    Ys = []
    n = len(nums)
    if n <= window_k:
        return np.array([]), np.array([])

    for _ in range(n_samples):
        # bootstrap index: elegir un index i (que tiene un siguiente draw disponible)
        # rango i in [window_k, n-1]
        i = int(rng.integers(window_k, n))
        # tomar ventana real
        window = copy.deepcopy(nums[i-window_k:i])
        next_real = copy.deepcopy(nums[i])

        # perturbar cada draw de la ventana
        window_pert = [perturb_draw(draw, rng, p_swap=p_swap, p_replace=p_replace, freq_probs=probs)
                       for draw in window]

        # perturb next_real para generar etiqueta sintética
        next_pert = perturb_draw(next_real, rng, p_swap=p_swap, p_replace=p_replace, freq_probs=probs)

        # convertir a one-hot usando make_onehot_draw
        seq_onehot = [make_onehot_draw(d) for d in window_pert]
        Xs.append(np.stack(seq_onehot, axis=0).astype(np.float32))

        label = np.zeros(NUM_MAX, dtype=np.float32)
        for num in next_pert:
            if 1 <= num <= NUM_MAX:
                label[num-1] = 1.0
        Ys.append(label)

    if not Xs:
        return np.array([]), np.array([])
    return np.stack(Xs, axis=0), np.stack(Ys, axis=0)


# ------------------ modelo y entrenamiento ------------------
def build_model(window_k=WINDOW_K, num_max=NUM_MAX):
    inp = keras.Input(shape=(window_k, num_max))
    x = layers.Masking()(inp)
    x = layers.LSTM(62)(x)
    x = layers.Dense(64, activation='relu')(x)
    out = layers.Dense(num_max, activation='sigmoid')(x)
    model = keras.Model(inputs=inp, outputs=out)
    model.compile(optimizer='adam', loss='binary_crossentropy', metrics=['accuracy'])
    return model


def train(epochs=49, batch_size=6, augment_factor=2, p_swap=0.15, p_replace=0.2, n_simul: int | None = None, window_k: int = WINDOW_K):
    """
    augment_factor: cuantas muestras sintéticas por muestra real (ej: 2 = duplica el dataset)
    """
    print("Cargando datos procesados...")
    df = load_processed_df()
    nums = df_to_numeros_list(df)   # lista de draws (cada draw lista de ints)

    # datos reales (X_real, y_real)
    X_real, y_real = build_sequences_from_nums(nums, window_k=window_k)
    if X_real.size == 0:
        raise RuntimeError("No hay secuencias para entrenar. Ejecuta ETL y procesa datos primero.")

    # número de muestras sintéticas que generaremos
    n_real = X_real.shape[0]
    if n_simul is not None:
        n_aug = max(0, int(n_simul))
    else:
        n_aug = max(1, int(n_real * (augment_factor - 1)))  # si augment_factor=2 -> n_aug = n_real


    print(f"Muestras reales: {n_real}, generando muestras sintéticas: {n_aug}")

    X_aug, y_aug = montecarlo_augment(nums, n_samples=n_aug, window_k=window_k,
                                      p_swap=p_swap, p_replace=p_replace, seed=SEED)


    # concatenar reales + sintéticas (si hay sintéticas)
    if X_aug.size:
        X = np.concatenate([X_real, X_aug], axis=0)
        y = np.concatenate([y_real, y_aug], axis=0)
    else:
        X, y = X_real, y_real

    print(f"Tamaño dataset final: X={X.shape}, y={y.shape}")

    # split train/val (80/20)
    split = int(0.8 * len(X))
    X_train, X_val = X[:split], X[split:]
    y_train, y_val = y[:split], y[split:]

    # build & train model (usa CPU/GPU según TF)
    model = build_model(window_k=window_k)

    os.makedirs(MODEL_DIR, exist_ok=True)
    callbacks = [
        keras.callbacks.EarlyStopping(monitor='val_loss', patience=5, restore_best_weights=True),
        keras.callbacks.ModelCheckpoint(os.path.join(MODEL_DIR, 'keras_lstm_best.keras'),
                                        monitor='val_loss', save_best_only=True)
    ]
    print(f"Entrenando Keras LSTM (epochs={epochs}, batch_size={batch_size}) ...")
    model.fit(X_train, y_train, validation_data=(X_val, y_val),
              epochs=epochs, batch_size=batch_size, callbacks=callbacks)

    
    # ------- Safe model saving for environments like Databricks (DBFS) -------
    import tempfile
    import shutil
    import errno
    def safe_save_model(model, keras_path, tf_dir):
        """
        Try to save model normally. If filesystem does not support direct binary writes (Errno 95),
        fall back to saving to a local temp dir and then copy to DBFS (if available) or attempt MLflow.
        """
        try:
            model.save(keras_path)
        except OSError as e:
            if getattr(e, 'errno', None) == errno.EOPNOTSUPP or 'Operation not supported' in str(e):
                tmpdir = tempfile.mkdtemp(prefix='model_save_')
                local_keras = os.path.join(tmpdir, os.path.basename(keras_path))
                local_tfdir = os.path.join(tmpdir, os.path.basename(tf_dir))
                try:
                    model.save(local_keras)
                    # Try copy to DBFS if dbutils available (Databricks)
                    try:
                        dbutils.fs.mkdirs("dbfs:/FileStore/models")
                        src = f"file:{local_keras}"
                        dst = f"dbfs:/FileStore/models/{os.path.basename(keras_path)}"
                        dbutils.fs.cp(src, dst, recurse=True)
                        try:
                            tf.saved_model.save(model, local_tfdir)
                            dbutils.fs.cp(f"file:{local_tfdir}", f"dbfs:/FileStore/models/{os.path.basename(tf_dir)}", recurse=True)
                        except Exception:
                            pass
                        print(f"Model saved to DBFS at dbfs:/FileStore/models/{os.path.basename(keras_path)}")
                        return
                    except Exception:
                        try:
                            import mlflow.keras
                            mlflow.keras.log_model(model, artifact_path=os.path.basename(keras_path))
                            print("Model logged with MLflow as fallback.")
                            return
                        except Exception as ex:
                            print("Warning: fallback save strategies failed:", ex)
                            raise
                finally:
                    shutil.rmtree(tmpdir, ignore_errors=True)
            else:
                raise
    # call safe save
    safe_save_model(model, MODEL_KERAS_FILE, MODEL_TF_DIR)
    # attempt to export SavedModel (non-fatal)
    try:
        if hasattr(model, "export"):
            model.export(MODEL_TF_DIR)
        else:
            tf.saved_model.save(model, MODEL_TF_DIR)
    except Exception:
        pass

    print("Entrenamiento y guardado completados.")
return MODEL_KERAS_FILE, MODEL_TF_DIR


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description="Entrenar modelo Keras con MonteCarlo augmentation")
    parser.add_argument("--epochs", type=int, default=50)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--augment-factor", type=float, default=2.0,
                        help="Factor de augmentación relativo (si no se usa --n_simul)")
    parser.add_argument("--p-swap", type=float, default=0.15)
    parser.add_argument("--p-replace", type=float, default=0.2)
    parser.add_argument("--n_simul", type=int, dest="n_simul", default=None,
                        help="Número absoluto de muestras sintéticas a generar (anula augment-factor si se proporciona)")
    parser.add_argument("--window-k", type=int, default=WINDOW_K, dest="window_k",
                    help=f"Tamaño de la ventana (WINDOW_K). Por defecto {WINDOW_K}.")

    args = parser.parse_args()

    train(epochs=args.epochs,
      batch_size=args.batch_size,
      augment_factor=args.augment_factor,
      p_swap=args.p_swap,
      p_replace=args.p_replace,
      n_simul=args.n_simul,
      window_k=args.window_k)

