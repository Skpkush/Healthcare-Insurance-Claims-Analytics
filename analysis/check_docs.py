"""Fail if the README, memo, model card or Power BI notes show a number that no script generated.

A number counts as found when a value in the document's source files, shown as a count, percentage,
or USD thousands or millions, rounds to it. It also fails on links to files that do not exist.
Run it after every edit: python analysis/check_docs.py

It cannot tell whether a number is described correctly, only that the value exists.
"""
import csv
import json
import re
import sys

from run_all import HERE, METRICS, flatten

ROOT = HERE.parent
ML = ROOT / "ml" / "reports"
ANALYSIS = [METRICS]
MODEL = [ML / "metrics.json", ML / "model_comparison.csv", ML / "threshold_analysis.csv", ML / "shap_importance.csv"]

# Document -> its sources, and the settings, labels and dates it may state that are not results.
DOCUMENTS = {
    "README.md": (ANALYSIS + MODEL, {"2008", "2009", "95%", "10%", "20%", "0.5", "3.11"}),
    "reports/EXECUTIVE_MEMO.md": (ANALYSIS, {"2009", "95%"}),
    "ml/reports/model_card.md": (ANALYSIS + MODEL, {"2009", "80", "20", "0.5", "90%", "1.0"}),
    "docs/power_bi_model.md": (ANALYSIS, {"0.5", "9", "10", "54", "0"}),
}
NAMES = ["F1", "PL-300", "AZ-900", "DP-900", "80/20"]


def numbers_in(path):
    """Every number in a generated file."""
    if path.suffix == ".json":
        for _, value in flatten(json.loads(path.read_text(encoding="utf-8"))):
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                yield float(value)
        return
    with path.open(encoding="utf-8", newline="") as file:
        for row in csv.reader(file):
            for cell in row:
                try:
                    yield float(cell)
                except ValueError:
                    pass


def broken_links(document, text):
    for target in re.findall(r"\]\(([^)\s]+)\)", text):
        if not re.match(r"[a-z]+:|#", target) and not (document.parent / target.split("#")[0]).exists():
            yield target


def shown_numbers(text):
    text = re.sub(r"```.*?```", "", text, flags=re.DOTALL)     # code blocks
    text = re.sub(r"`[^`]*`", "", text)                        # code and file names
    text = re.sub(r"\]\([^)]*\)", "]", text)                   # link targets
    text = re.sub(r"(^|\[)\d+\. ", r"\1", text, flags=re.MULTILINE)  # list numbers
    text = re.sub(r"\bfinding \d\b", "finding", text)
    for name in NAMES:
        text = text.replace(name, "")
    return re.findall(r"\$?\d[\d,]*(?:\.\d+)?[%MK]?", text)


def check(name, sources, allowed_words):
    document = ROOT / name
    text = document.read_text(encoding="utf-8")
    problems = [f"broken link {target}" for target in broken_links(document, text)]
    values = [value for source in sources for value in numbers_in(source)]
    # Queue sizes, costs and recovery rates are also used as keys.
    metrics = json.loads(METRICS.read_text(encoding="utf-8"))
    keys = {float(n) for path, _ in flatten(metrics) for n in re.findall(r"(?<=[/-])\d+(?=[/-]|$)", path)}
    found = 0
    for token in shown_numbers(text):
        token = token.rstrip(",")
        if token in allowed_words:
            continue
        digits = token.strip("$%MK").replace(",", "")
        number, decimals = float(digits), len(digits.partition(".")[2])
        scale = {"%": 100, "M": 1e-6, "K": 1e-3}.get(token[-1], 1)
        # Half a unit of the last digit shown, plus the four-decimal rounding in the files.
        tolerance = 0.5 * 10 ** -decimals + 1e-9 + (0.00005 * scale if scale >= 1 else 0)
        whole = scale == 1 and not decimals   # a small share must not pass for a count
        if any(abs(v * scale - number) <= tolerance and (not whole or v >= 1) for v in values) \
                or (scale == 1 and number in keys):
            found += 1
        else:
            problems.append(f"no source for {token}")
    print(f"{'FAIL' if problems else 'ok'}  {name}: {found} numbers traced to generated files")
    return [f"{name}: {problem}" for problem in problems]


def main():
    problems = [p for name, (sources, words) in DOCUMENTS.items() for p in check(name, sources, words)]
    if problems:
        sys.exit("\n".join(problems))


if __name__ == "__main__":
    main()
