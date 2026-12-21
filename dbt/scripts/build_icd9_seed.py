"""Build seeds/icd9_diagnosis_descriptions.csv from the CMS ICD-9-CM v32 descriptions file.

Downloads the CMS zip into a fresh temporary folder (outside the repo), reads the long
diagnosis descriptions, and writes code,description with codes kept without dots, which
is the format the Kaggle claims use.

Usage:  python dbt/scripts/build_icd9_seed.py
"""
import csv
import io
import sys
import tempfile
import urllib.request
import zipfile
from pathlib import Path

SOURCE_URL = (
    "https://www.cms.gov/medicare/coding/icd9providerdiagnosticcodes/downloads/"
    "icd-9-cm-v32-master-descriptions.zip"
)
LONG_DX_FILE = "CMS32_DESC_LONG_DX.txt"
SEED = Path(__file__).resolve().parents[1] / "seeds" / "icd9_diagnosis_descriptions.csv"


def download(url: str, folder: Path) -> Path:
    target = folder / "icd9_v32.zip"
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (seed-builder)"})
    with urllib.request.urlopen(request, timeout=120) as response, target.open("wb") as out:
        out.write(response.read())
    return target


def parse(zip_path: Path) -> list[tuple[str, str]]:
    with zipfile.ZipFile(zip_path) as archive:
        name = next((n for n in archive.namelist() if n.endswith(LONG_DX_FILE)), None)
        if name is None:
            sys.exit(f"{LONG_DX_FILE} not found in {zip_path.name}: {archive.namelist()}")
        text = archive.read(name).decode("latin-1")
    rows = []
    for line in io.StringIO(text):
        line = line.rstrip("\r\n")
        if not line.strip():
            continue
        code, _, description = line.partition(" ")
        rows.append((code.strip(), description.strip()))
    codes = [c for c, _ in rows]
    if len(codes) != len(set(codes)):
        sys.exit("duplicate codes in source file")
    return rows


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="icd9_") as tmp:
        rows = parse(download(SOURCE_URL, Path(tmp)))
    SEED.parent.mkdir(parents=True, exist_ok=True)
    with SEED.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["diagnosis_code", "description"])
        writer.writerows(sorted(rows))
    print(f"wrote {len(rows)} codes to {SEED}")


if __name__ == "__main__":
    main()
