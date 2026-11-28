"""Evaluation metrics shared by all models (NumPy / scikit-learn on collected predictions)."""
import numpy as np
from sklearn.metrics import (average_precision_score, balanced_accuracy_score, brier_score_loss, f1_score,
                             precision_score, recall_score, roc_auc_score)


def best_f1_threshold(y, p):
    """Threshold that maximises F1 (chosen on the validation year, then frozen for the test year)."""
    order = np.argsort(-p)
    ys, ps = y[order], p[order]
    tp = np.cumsum(ys)
    fp = np.cumsum(1 - ys)
    prec = tp / np.maximum(tp + fp, 1)
    rec = tp / max(ys.sum(), 1)
    f1 = 2 * prec * rec / np.maximum(prec + rec, 1e-12)
    i = int(np.argmax(f1))
    return float(ps[i])


def binary_metrics(y, p, thr):
    y, p = np.asarray(y).astype(int), np.asarray(p, dtype=float)
    yhat = (p >= thr).astype(int)
    single = len(np.unique(y)) < 2
    return {"n": int(len(y)), "positive_rate": float(y.mean()),
            "roc_auc": float("nan") if single else float(roc_auc_score(y, p)),
            "pr_auc": float("nan") if single else float(average_precision_score(y, p)),
            "brier": float(brier_score_loss(y, np.clip(p, 0, 1))),
            "threshold": float(thr), "f1": float(f1_score(y, yhat, zero_division=0)),
            "precision": float(precision_score(y, yhat, zero_division=0)),
            "recall": float(recall_score(y, yhat, zero_division=0)),
            "balanced_accuracy": float(balanced_accuracy_score(y, yhat))}


def bootstrap_ci(y, p, fn, n=200, seed=0):
    """95% percentile bootstrap interval of a metric fn(y, p)."""
    rng = np.random.default_rng(seed)
    y, p = np.asarray(y), np.asarray(p)
    vals = []
    for _ in range(n):
        i = rng.integers(0, len(y), len(y))
        if y[i].min() != y[i].max():
            vals.append(fn(y[i], p[i]))
    return [float(np.percentile(vals, 2.5)), float(np.percentile(vals, 97.5))]


def poisson_deviance(y, mu):
    y, mu = np.asarray(y, float), np.clip(np.asarray(mu, float), 1e-9, None)
    term = np.where(y > 0, y * np.log(np.where(y > 0, y, 1) / mu), 0.0)
    return float(2 * np.mean(term - (y - mu)))


def count_metrics(y, mu):
    y, mu = np.asarray(y, float), np.asarray(mu, float)
    null = np.full_like(y, y.mean())
    dev, dev0 = poisson_deviance(y, mu), poisson_deviance(y, null)
    out = {"n": int(len(y)), "mean_y": float(y.mean()), "mean_pred": float(mu.mean()),
           "mae": float(np.mean(np.abs(y - mu))), "rmse": float(np.sqrt(np.mean((y - mu) ** 2))),
           "poisson_deviance": dev, "deviance_explained": float(1 - dev / dev0) if dev0 > 0 else float("nan")}
    if 0 < (y > 0).mean() < 1:
        out["auc_any_crash"] = float(roc_auc_score((y > 0).astype(int), mu))
    return out


def hotspot_hit_rate(df, score, k_fracs=(0.01, 0.05, 0.10), unit="day", y="y"):
    """Hit rate and PAI when the top-k% scored cells of every time unit are flagged.

    hit_rate = share of all crashes that fall in flagged cells
    PAI (Predictive Accuracy Index, Chainey et al. 2008) = hit_rate / area_fraction
    """
    out = {}
    for k in k_fracs:
        hits, total = 0.0, 0.0
        for _, g in df.groupby(unit):
            n_flag = max(1, int(round(k * len(g))))
            top = g.nlargest(n_flag, score)
            hits += top[y].sum()
            total += g[y].sum()
        hr = hits / total if total else float("nan")
        out[f"top{int(k * 100)}pct"] = {"hit_rate": float(hr), "pai": float(hr / k)}
    return out
