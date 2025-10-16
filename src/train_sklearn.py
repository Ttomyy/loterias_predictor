import os
import joblib
import numpy as np
import argparse
from sklearn.multioutput import MultiOutputClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import f1_score, hamming_loss

try:
    from src.utils_ml import load_processed_df, df_to_numeros_list
except Exception:
    from utils_ml import load_processed_df, df_to_numeros_list

MODEL_DIR = os.path.join(os.path.dirname(__file__), '..', 'models')
MODEL_FILE = os.path.join(MODEL_DIR, 'rf_multijoblib.pkl')
WINDOW_K = 10
NUM_MAX = 49


# ---------------- helpers ----------------
def build_X_y_from_list(numeros_list, window_k=WINDOW_K):
    """Igual que build_X_y pero recibe lista de draws en lugar de df"""
    X_rows, y_rows = [], []
    for i in range(window_k, len(numeros_list)):
        prev = numeros_list[i-window_k:i]
        counts = np.zeros(NUM_MAX, dtype=int)
        for draw in prev:
            for n in draw:
                counts[n-1] += 1
        last = np.zeros(NUM_MAX, dtype=int)
        for n in prev[-1]:
            last[n-1] = 1
        idx_norm = np.array([i / max(1, len(numeros_list))])
        feat = np.concatenate([counts, last, idx_norm])
        X_rows.append(feat)

        label = np.zeros(NUM_MAX, dtype=int)
        for n in numeros_list[i]:
            label[n-1] = 1
        y_rows.append(label)
    if not X_rows:
        return np.array([]), np.array([])
    return np.vstack(X_rows), np.vstack(y_rows)


def build_X_y(df, window_k=WINDOW_K):
    return build_X_y_from_list(df_to_numeros_list(df), window_k)


def empirical_freq(numeros_list):
    flat = [n for row in numeros_list for n in row]
    counts = np.zeros(NUM_MAX, dtype=float)
    for v in flat:
        if 1 <= v <= NUM_MAX:
            counts[v-1] += 1
    counts = counts + 1e-6
    return counts / counts.sum()


def perturb_draw(draw, rng, p_swap=0.15, p_replace=0.2, freq_probs=None):
    new = list(draw)
    if len(new) >= 2 and rng.random() < p_swap:
        i, j = rng.choice(len(new), size=2, replace=False)
        new[i], new[j] = new[j], new[i]
    if rng.random() < p_replace:
        idx = int(rng.integers(0, len(new)))
        if freq_probs is not None:
            cand = int(rng.choice(np.arange(1, NUM_MAX+1), p=freq_probs))
        else:
            cand = int(rng.integers(1, NUM_MAX+1))
        new[idx] = cand
    # asegurar unicidad
    return list(dict.fromkeys(new))[:len(draw)]


def montecarlo_augment(numeros_list, n_samples, window_k=WINDOW_K,
                       p_swap=0.15, p_replace=0.2, seed=None):
    rng = np.random.default_rng(seed)
    probs = empirical_freq(numeros_list)
    augmented = []
    n = len(numeros_list)
    if n <= window_k:
        return []
    for _ in range(n_samples):
        i = int(rng.integers(window_k, n))
        window = [perturb_draw(d, rng, p_swap=p_swap, p_replace=p_replace, freq_probs=probs)
                  for d in numeros_list[i-window_k:i]]
        next_draw = perturb_draw(numeros_list[i], rng, p_swap=p_swap, p_replace=p_replace, freq_probs=probs)
        augmented.extend(window)
        augmented.append(next_draw)
    return augmented


# ---------------- training ----------------
def train(n_simul=0):
    df = load_processed_df()
    numeros_list = df_to_numeros_list(df)

    # Datos reales
    X_real, y_real = build_X_y_from_list(numeros_list, window_k=WINDOW_K)

    # Datos sintéticos
    if n_simul > 0:
        print(f"Generando {n_simul} draws sintéticos con MonteCarlo...")
        nums_aug = montecarlo_augment(numeros_list, n_simul, window_k=WINDOW_K, seed=42)
        X_aug, y_aug = build_X_y_from_list(nums_aug, window_k=WINDOW_K)
        if X_aug.size and y_aug.size:
            X = np.concatenate([X_real, X_aug], axis=0)
            y = np.concatenate([y_real, y_aug], axis=0)
        else:
            X, y = X_real, y_real
    else:
        X, y = X_real, y_real

    print(f"Dataset final: X={X.shape}, y={y.shape}")

    # Split
    split = int(0.8 * len(X))
    X_train, X_test = X[:split], X[split:]
    y_train, y_test = y[:split], y[split:]

    clf = MultiOutputClassifier(RandomForestClassifier(n_estimators=500, n_jobs=-1, random_state=42), n_jobs=-1)
    print('Entrenando SKLearn RandomForest...')
    clf.fit(X_train, y_train)

    y_pred = clf.predict(X_test)
    try:
        f1 = f1_score(y_test, y_pred, average='micro')
    except Exception:
        f1 = None
    ham = hamming_loss(y_test, y_pred)

    os.makedirs(MODEL_DIR, exist_ok=True)
    joblib.dump(clf, MODEL_FILE)
    print('SKLearn Modelo guardado en', MODEL_FILE)
    print('Eval f1_micro=', f1, 'hamming_loss=', ham)


"""if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument("--n_simul", type=int, default=0, help="Número de draws sintéticos a generar")
    args = parser.parse_args()
    train(n_simul=args.n_simul)
"""

if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description="Entrenar SKLearn RF con opcional MonteCarlo augmentation")
    parser.add_argument("--n-simul", "--n_simul", type=int, default=0, dest="n_simul",
                        help="Número de draws sintéticos a generar")
    parser.add_argument("--window-k", "--window_k", type=int, default=WINDOW_K, dest="window_k",
                        help=f"WINDOW_K (ventana temporal). Default={WINDOW_K}")
    parser.add_argument("--n-estimators", "--n_estimators", type=int, default=500, dest="n_estimators",
                        help="Número de árboles RandomForest (default 500)")
    parser.add_argument("--n-jobs", type=int, default=-1, dest="n_jobs",
                        help="n_jobs para RandomForest (default -1)")
    parser.add_argument("--seed", type=int, default=42, dest="seed", help="Seed para random")
    args = parser.parse_args()

    # set seed
    np.random.seed(args.seed)
    # genere datos y entrenamiento usando window_k y n_simul
    # update global constants locally
    WINDOW_K_used = int(args.window_k)

    # Build X,y using WINDOW_K_used
    df = load_processed_df()
    numeros_list = df_to_numeros_list(df)

    # Datos reales
    X_real, y_real = build_X_y_from_list(numeros_list, window_k=WINDOW_K_used)

    if args.n_simul > 0:
        print(f"Generando {args.n_simul} draws sintéticos con MonteCarlo (window_k={WINDOW_K_used})...")
        nums_aug = montecarlo_augment(numeros_list, args.n_simul, window_k=WINDOW_K_used, seed=args.seed)
        X_aug, y_aug = build_X_y_from_list(nums_aug, window_k=WINDOW_K_used)
        if X_aug.size and y_aug.size:
            X = np.concatenate([X_real, X_aug], axis=0)
            y = np.concatenate([y_real, y_aug], axis=0)
        else:
            X, y = X_real, y_real
    else:
        X, y = X_real, y_real

    print(f"Dataset final: X={X.shape}, y={y.shape}")

    # Split
    split = int(0.8 * len(X))
    X_train, X_test = X[:split], X[split:]
    y_train, y_test = y[:split], y[split:]

    # Construir clasificador con parámetros pasados
    from sklearn.multioutput import MultiOutputClassifier
    from sklearn.ensemble import RandomForestClassifier

    clf = MultiOutputClassifier(RandomForestClassifier(n_estimators=args.n_estimators, n_jobs=args.n_jobs, random_state=args.seed), n_jobs=args.n_jobs)
    print('Entrenando SKLearn RandomForest...')
    clf.fit(X_train, y_train)

    y_pred = clf.predict(X_test)
    try:
        f1 = f1_score(y_test, y_pred, average='micro')
    except Exception:
        f1 = None
    ham = hamming_loss(y_test, y_pred)

    os.makedirs(MODEL_DIR, exist_ok=True)
    joblib.dump(clf, MODEL_FILE)
    print('SKLearn Modelo guardado en', MODEL_FILE)
    print('Eval f1_micro=', f1, 'hamming_loss=', ham)
