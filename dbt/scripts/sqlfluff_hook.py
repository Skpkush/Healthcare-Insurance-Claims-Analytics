"""pre-commit entry point: lint staged dbt SQL with sqlfluff's dbt templater.

The dbt templater compiles models, so it needs the DB_* variables. They are read from
the repo's .env when it exists (local use); in CI they are already in the environment.
"""
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]


def main() -> int:
    load_dotenv(ROOT / ".env")
    files = sys.argv[1:]
    if not files:
        return 0
    return subprocess.call([sys.executable, "-m", "sqlfluff", "lint", *files], cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main())
