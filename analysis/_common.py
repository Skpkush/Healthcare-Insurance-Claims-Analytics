"""Shared helpers for the numbered analyses: database access, intervals and metrics output.

Every analysis reads only from the dbt schema `marts` and writes its figures to
reports/metrics.json under its own key.
"""
import json
import os
import time
from contextlib import contextmanager
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg
from dotenv import load_dotenv
from scipy.stats import binomtest

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
FIGURES = REPORTS / "figures"
METRICS = REPORTS / "metrics.json"
SEED = 42

# Same meaning as in the Power BI report: coral is flagged, blue is everything else.
FLAGGED, OTHER, INK, GRID = "#D9603B", "#2F6F9F", "#1F2933", "#E3E6EB"
QUARTILES = ["Q1 (Lowest)", "Q2", "Q3", "Q4 (Highest)"]

plt.rcParams.update({
    "figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False,
    "axes.edgecolor": GRID, "axes.labelcolor": INK, "text.color": INK, "xtick.color": INK,
    "ytick.color": INK, "axes.titleweight": "bold", "axes.titlelocation": "left",
})


def query(sql):
    load_dotenv(ROOT / ".env")
    settings = {key: os.environ[f"DB_{key.upper()}"] for key in ("host", "port", "user", "password")}
    with psycopg.connect(dbname=os.environ["DB_NAME"], **settings) as connection:
        cursor = connection.execute(sql)
        frame = pd.DataFrame(cursor.fetchall(), columns=[column.name for column in cursor.description])
    # Postgres numeric arrives as Decimal objects.
    for column in frame.columns[frame.dtypes == object]:
        try:
            frame[column] = frame[column].astype(float)
        except (TypeError, ValueError):
            pass
    return frame


def wilson(successes, n):
    """Wilson 95% interval for a proportion."""
    interval = binomtest(int(successes), int(n)).proportion_ci(0.95, method="wilson")
    return interval.low, interval.high


def share(successes, n):
    """A proportion with its counts and Wilson 95% interval, ready for metrics.json."""
    low, high = wilson(successes, n)
    return {"count": int(successes), "n": int(n), "share": successes / n, "ci_low": low, "ci_high": high}


def percentile_interval(draws):
    return tuple(np.percentile(draws, [2.5, 97.5]))


def _clean(value):
    if isinstance(value, dict):
        return {str(k): _clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clean(v) for v in value]
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        # Dollar amounts to the dollar, ratios to four decimals.
        return int(round(value)) if abs(value) >= 1000 else round(float(value), 4)
    return value


@contextmanager
def _metrics_lock():
    """run_all.py runs several analyses at once and they share one metrics file."""
    lock = METRICS.with_suffix(".lock")
    for _ in range(300):
        try:
            os.close(os.open(lock, os.O_CREAT | os.O_EXCL))
            break
        except (FileExistsError, PermissionError):
            time.sleep(0.1)
    else:
        raise TimeoutError(f"{lock} is still there; delete it if no analysis is running")
    try:
        yield
    finally:
        lock.unlink()


def save_metrics(section, values):
    REPORTS.mkdir(exist_ok=True)
    with _metrics_lock():
        return _write_metrics(section, values)


def _write_metrics(section, values):
    metrics = json.loads(METRICS.read_text(encoding="utf-8")) if METRICS.exists() else {}
    metrics[section] = _clean(values)
    text = json.dumps(dict(sorted(metrics.items())), indent=2)
    METRICS.write_text(text + "\n", encoding="utf-8", newline="\n")
    return metrics[section]


def save_table(frame, name):
    REPORTS.mkdir(exist_ok=True)
    frame.to_csv(REPORTS / name, index=False, lineterminator="\n")


def save_figure(figure, name):
    FIGURES.mkdir(parents=True, exist_ok=True)
    figure.savefig(FIGURES / name, bbox_inches="tight", dpi=130, metadata={"Software": None})
