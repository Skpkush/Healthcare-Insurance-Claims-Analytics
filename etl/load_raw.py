"""
Load the Kaggle "Healthcare Provider Fraud Detection" CSVs into Postgres schema `raw`.

Each CSV is loaded as-is: every column is TEXT and keeps its original name,
lower-cased. Typing, renaming and cleaning happen later in dbt (staging layer).

The load uses Postgres COPY through psycopg, which streams the file to the
server in one command instead of issuing INSERT statements row by row.

Idempotent: each table is emptied and loaded inside its own transaction, so a
re-run replaces the rows and a failed load leaves the previous ones in place.

Usage:
    python etl/load_raw.py                 # uses data/raw/
    python etl/load_raw.py --data-dir PATH

Connection settings come from environment variables (or a .env file):
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD
"""
from __future__ import annotations

import argparse
import csv
import logging
import os
import re
import sys
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = ROOT / "data" / "raw"
SCHEMA = "raw"
COPY_BLOCK_BYTES = 1 << 20  # 1 MiB per write to the COPY stream

# Kaggle file prefix -> raw table name. Kaggle names carry a timestamp suffix,
# e.g. Train_Inpatientdata-1542865627584.csv.
FILES = {
    "Train": "train_providers",
    "Train_Beneficiarydata": "train_beneficiary",
    "Train_Inpatientdata": "train_inpatient",
    "Train_Outpatientdata": "train_outpatient",
    "Test": "test_providers",
    "Test_Beneficiarydata": "test_beneficiary",
    "Test_Inpatientdata": "test_inpatient",
    "Test_Outpatientdata": "test_outpatient",
}

REQUIRED_ENV = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD")

log = logging.getLogger("load_raw")


def find_csv(data_dir: Path, prefix: str) -> Path:
    """Return the single CSV for a Kaggle prefix (`<prefix>.csv` or `<prefix>-<digits>.csv`)."""
    pattern = re.compile(rf"^{re.escape(prefix)}(-\d+)?\.csv$", re.IGNORECASE)
    matches = sorted(p for p in data_dir.iterdir() if p.is_file() and pattern.match(p.name))
    if not matches:
        raise FileNotFoundError(f"No CSV for '{prefix}' in {data_dir} (expected {prefix}-<timestamp>.csv)")
    if len(matches) > 1:
        names = ", ".join(p.name for p in matches)
        raise RuntimeError(f"More than one CSV for '{prefix}' in {data_dir}: {names}")
    return matches[0]


def read_header(path: Path) -> list[str]:
    """Read the header row and return lower-cased column names; fail on empty or duplicate names."""
    with path.open(newline="", encoding="utf-8-sig") as f:
        header = next(csv.reader(f), None)
    if not header:
        raise ValueError(f"{path.name} has no header row")
    columns = [c.strip().lower() for c in header]
    if any(not c for c in columns):
        raise ValueError(f"{path.name} has an empty column name")
    dupes = {c for c in columns if columns.count(c) > 1}
    if dupes:
        raise ValueError(f"{path.name} has duplicate column names after lower-casing: {sorted(dupes)}")
    return columns


def load_table(conn: psycopg.Connection, path: Path, table: str) -> int:
    """Empty and COPY one table in a single transaction. Returns the loaded row count."""
    columns = read_header(path)
    target = sql.Identifier(SCHEMA, table)
    col_defs = sql.SQL(", ").join(sql.SQL("{} text").format(sql.Identifier(c)) for c in columns)
    col_list = sql.SQL(", ").join(sql.Identifier(c) for c in columns)

    with conn.transaction(), conn.cursor() as cur:
        # Not DROP: the dbt staging views depend on these tables. If the CSV columns ever
        # change, COPY fails and the old rows stay.
        cur.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(target, col_defs))
        cur.execute(sql.SQL("TRUNCATE {}").format(target))

        copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(target, col_list)
        # utf-8-sig strips a byte-order mark if the file has one.
        with path.open(encoding="utf-8-sig", newline="") as f, cur.copy(copy_stmt) as copy:
            while block := f.read(COPY_BLOCK_BYTES):
                copy.write(block)

        cur.execute(sql.SQL("SELECT count(*) FROM {}").format(target))
        n_rows = cur.fetchone()[0]
        if n_rows == 0:
            raise RuntimeError(f"{SCHEMA}.{table} loaded 0 rows from {path.name}")
    return n_rows


def connect() -> psycopg.Connection:
    load_dotenv(ROOT / ".env")
    missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
    if missing:
        raise RuntimeError(f"Missing environment variables: {', '.join(missing)} (copy .env.example to .env)")
    # autocommit so each conn.transaction() block is its own top-level transaction.
    return psycopg.connect(
        autocommit=True,
        host=os.environ["DB_HOST"],
        port=os.environ["DB_PORT"],
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR, help="folder with the Kaggle CSVs")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    data_dir = args.data_dir.resolve()
    if not data_dir.is_dir():
        log.error("Data folder not found: %s", data_dir)
        return 1

    # Resolve every file before touching the database, so a missing file fails fast.
    try:
        plan = [(find_csv(data_dir, prefix), table) for prefix, table in FILES.items()]
    except (FileNotFoundError, RuntimeError) as exc:
        log.error("%s", exc)
        return 1

    counts: dict[str, int] = {}
    with connect() as conn:
        with conn.transaction():
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
        for path, table in plan:
            log.info("Loading %s -> %s.%s", path.name, SCHEMA, table)
            counts[table] = load_table(conn, path, table)
            log.info("  %s.%s: %s rows", SCHEMA, table, f"{counts[table]:,}")

    log.info("Row counts:")
    for table, n in counts.items():
        log.info("  %-22s %12s", f"{SCHEMA}.{table}", f"{n:,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
