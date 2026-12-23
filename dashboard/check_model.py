"""Best-practice checks on the Power BI model files (TMDL). Fails if any check finds a problem.

Run: python dashboard/check_model.py
"""
import re
import sys
from pathlib import Path

MODEL = Path(__file__).parent / "Healthcare_Claim_Analytics.SemanticModel" / "definition"


def blocks(text, kind):
    """(name, description line, body) for each measure or column in a table file."""
    pattern = rf"^((?:\t///[^\n]*\n)*)\t{kind} ('[^']+'|\S+)([^\n]*\n(?:\t\t[^\n]*\n|\s*\n)*)"
    for match in re.finditer(pattern, text + "\n", flags=re.MULTILINE):
        yield match[2].strip("'"), match[1].strip(), match[3]


def main():
    problems, measures, columns = [], 0, 0
    relationships = (MODEL / "relationships.tmdl").read_text(encoding="utf-8-sig")
    for setting in ("crossFilteringBehavior: bothDirections", "toCardinality: many"):
        problems += [f"relationship with {setting}"] * relationships.count(setting)
    for path in sorted((MODEL / "tables").glob("*.tmdl")):
        text = path.read_text(encoding="utf-8-sig").replace("\r\n", "\n")
        for name, description, body in blocks(text, "measure"):
            measures += 1
            for missing, found in (("description", description), ("format string", "formatString" in body),
                                   ("display folder", "displayFolder:" in body)):
                if not found:
                    problems.append(f"{path.stem}[{name}] has no {missing}")
        for name, description, body in blocks(text, "column"):
            columns += 1
            if "isHidden" not in body and not description:
                problems.append(f"{path.stem}[{name}] is visible and has no description")
            if re.search(r"summarizeBy: (?!none)", body):
                problems.append(f"{path.stem}[{name}] has a default summarization")
        expected = len(re.findall(r"^\t(?:measure|column) ", text, flags=re.MULTILINE))
        parsed = sum(1 for kind in ("measure", "column") for _ in blocks(text, kind))
        if expected != parsed:
            problems.append(f"{path.name}: read {parsed} of {expected} measures and columns")
    if problems:
        sys.exit("\n".join(problems))
    print(f"ok  {measures} measures and {columns} columns, no problems")


if __name__ == "__main__":
    main()
