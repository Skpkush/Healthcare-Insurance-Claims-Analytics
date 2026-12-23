"""Run every numbered analysis and rebuild reports/.

python analysis/run_all.py            run each analysis as a notebook in a fresh kernel, save the .ipynb
python analysis/run_all.py --check    run the .py scripts and fail if any figure differs from the
                                      committed reports/metrics.json (used by CI)
"""
import argparse
import json
import math
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
METRICS = HERE.parent / "reports" / "metrics.json"
SCRIPTS = sorted(HERE.glob("[0-9][0-9]_*.py"))
WORKERS = 3
# Resampling and model fitting can differ slightly between machines and library versions.
RELATIVE_TOLERANCE, ABSOLUTE_TOLERANCE = 0.02, 0.005


def run_notebook(script):
    import jupytext
    from nbclient import NotebookClient

    notebook = jupytext.read(script)
    notebook.metadata = {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}}
    NotebookClient(notebook, timeout=600, kernel_name="python3", record_timing=False,
                   resources={"metadata": {"path": str(HERE)}}).execute()
    for number, cell in enumerate(notebook.cells):
        cell.id = f"cell-{number:02d}"
        cell.metadata = {}
    jupytext.write(notebook, script.with_suffix(".ipynb"), fmt="ipynb")


def run_script(script):
    environment = os.environ | {"MPLBACKEND": "Agg", "PYTHONUTF8": "1"}
    done = subprocess.run([sys.executable, "-W", "ignore", script], cwd=HERE, env=environment,
                          capture_output=True, text=True, encoding="utf-8")
    if done.returncode:
        raise RuntimeError(f"{script.name} failed:\n{done.stderr}")


def flatten(value, path=""):
    if isinstance(value, dict):
        for key, item in value.items():
            yield from flatten(item, f"{path}/{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from flatten(item, f"{path}/{index}")
    else:
        yield path, value


def differences(expected, actual):
    expected, actual = dict(flatten(expected)), dict(flatten(actual))
    for path in sorted(expected.keys() | actual.keys()):
        old, new = expected.get(path), actual.get(path)
        numbers = all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in (old, new))
        same = math.isclose(old, new, rel_tol=RELATIVE_TOLERANCE, abs_tol=ABSOLUTE_TOLERANCE) if numbers else old == new
        if not same:
            yield f"{path}: committed {old}, now {new}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true")
    check = parser.parse_args().check
    committed = json.loads(METRICS.read_text(encoding="utf-8")) if check else None
    METRICS.unlink(missing_ok=True)
    try:
        with ThreadPoolExecutor(WORKERS) as pool:
            for script, _ in zip(SCRIPTS, pool.map(run_script if check else run_notebook, SCRIPTS)):
                print(f"ok  {script.name}", flush=True)
        problems = list(differences(committed, json.loads(METRICS.read_text(encoding="utf-8")))) if check else []
    finally:
        if check:
            METRICS.write_text(json.dumps(committed, indent=2) + "\n", encoding="utf-8", newline="\n")
    if problems:
        sys.exit("Figures differ from the committed reports/metrics.json:\n" + "\n".join(problems))
    if check:
        print("All figures match the committed reports/metrics.json.")


if __name__ == "__main__":
    main()
