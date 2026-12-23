"""Fail if reports/EXECUTIVE_MEMO.md contains a number that is not in reports/metrics.json.

A number counts as found when some metric, shown as a count, percentage, or USD thousands or
millions, rounds to it. Run it after every edit of the memo: python analysis/check_memo.py
"""
import json
import re
import sys

from run_all import METRICS, flatten

IGNORED = {"2009"}   # the year the claims cover
CONFIDENCE_LEVEL = {"95%"}


def main():
    metrics = json.loads(METRICS.read_text(encoding="utf-8"))
    values = [v for _, v in flatten(metrics) if isinstance(v, (int, float)) and not isinstance(v, bool)]
    # Queue sizes, costs and recovery rates are also used as keys.
    keys = {float(n) for path, _ in flatten(metrics) for n in re.findall(r"(?<=[/-])\d+(?=[/-]|$)", path)}
    text = METRICS.with_name("EXECUTIVE_MEMO.md").read_text(encoding="utf-8")
    text = re.sub(r"\]\([^)]*\)", "]", text)               # link targets
    text = re.sub(r"^\d+\. ", "", text, flags=re.MULTILINE)  # list numbers
    text = re.sub(r"\bfinding \d\b", "finding", text)
    missing, found = [], 0
    for token in re.findall(r"\$?\d[\d,]*(?:\.\d+)?[%MK]?", text):
        if token in IGNORED or token in CONFIDENCE_LEVEL:
            continue
        number = float(token.strip("$%MK").replace(",", ""))
        decimals = len(token.strip("$%MK").partition(".")[2])
        scale = {"%": 100, "M": 1e-6, "K": 1e-3}.get(token[-1], 1)
        # Half a unit of the last digit shown, plus the four-decimal rounding in the file.
        allowed = 0.5 * 10 ** -decimals + 1e-9 + (0.00005 * scale if scale >= 1 else 0)
        if any(abs(v * scale - number) <= allowed for v in values) or (scale == 1 and number in keys):
            found += 1
        else:
            missing.append(token)
    if missing:
        sys.exit(f"Not in metrics.json: {', '.join(missing)}")
    print(f"All {found} numbers in the memo are in metrics.json.")


if __name__ == "__main__":
    main()
