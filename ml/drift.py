"""Data drift as PSI (population stability index) against the distribution the model was trained on.

One definition for the training pipeline (writes the profile next to the model), the drift-api service (live requests)
and the Airflow drift job (offline store), so the three always agree. Only numpy, no labels needed.
"""

import numpy as np

THRESHOLD = 0.2  # usual reading of PSI: < 0.1 stable, 0.1-0.2 watch, > 0.2 changed
FLOOR = 1e-4  # an empty bin counts as this share, otherwise the logarithm is infinite


def shares(values, edges) -> np.ndarray:
    """Share of `values` in each bin cut at `edges`, with one last bin for missing values."""
    v = np.asarray(values, dtype="float64")
    if not v.size:
        raise ValueError("drift needs at least one row")
    missing = np.isnan(v)
    counts = np.bincount(np.searchsorted(edges, v[~missing], side="right"), minlength=len(edges) + 1)
    return np.append(counts, missing.sum()) / v.size


def profile(columns: dict, bins: int = 10) -> dict:
    """JSON-ready reference per column: inner bin edges at the quantiles, and the share of rows in each bin."""
    out = {}
    for name, values in columns.items():
        v = np.asarray(values, dtype="float64")
        known = v[~np.isnan(v)]
        # unique: a count feature repeats the same quantile, which would leave empty bins
        edges = np.unique(np.quantile(known, np.arange(1, bins) / bins)) if known.size else np.array([])
        out[name] = {"edges": edges.tolist(), "shares": shares(v, edges).tolist()}
    return out


def compare(reference: dict, columns: dict) -> dict[str, float]:
    """PSI of every profiled column: 0 means the same distribution."""
    out = {}
    for name, ref in reference.items():
        old = np.maximum(ref["shares"], FLOOR)
        new = np.maximum(shares(columns[name], ref["edges"]), FLOOR)
        out[name] = float(np.sum((new - old) * np.log(new / old)))
    return out
