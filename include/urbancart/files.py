"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import csv
import datetime as dt
import re
from pathlib import Path

# S03.csv, s03.csv, S03_v2.csv ...  (group 1 = store id, group 2 = version number or None)
FILE_NAME = re.compile(r"(S[0-9]+)(?:_v([0-9]+))?\.csv", re.IGNORECASE)


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    folder = Path(landing_dir) / "sales" / business_date.isoformat()
    if not folder.is_dir():
        return {}

    best: dict[str, tuple[int, Path]] = {}               # store_id -> (version, path)
    for path in sorted(folder.iterdir()):
        match = FILE_NAME.fullmatch(path.name)
        if not match or not path.is_file():
            continue                                     # .part, README.txt, .DS_Store ...
        if path.stat().st_size == 0:
            continue                                     # a failed upload
        store_id = match.group(1).upper()
        version = int(match.group(2) or 1)               # no _vN means version 1
        if store_id not in best or version > best[store_id][0]:
            best[store_id] = (version, path)

    return {store_id: best[store_id][1] for store_id in sorted(best)}


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    result = []
    with open(Path(landing_dir) / "stores.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            opened_on = dt.date.fromisoformat(row["opened_on"].strip())
            closed_text = (row["closed_on"] or "").strip()
            is_opened = opened_on <= business_date
            is_not_closed = not closed_text or business_date < dt.date.fromisoformat(closed_text)
            if is_opened and is_not_closed:
                result.append(row["store_id"].strip().upper())
    return sorted(result)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = expected_stores(landing_dir, business_date)
    if not expected:
        return True
    found = list_sales_files(landing_dir, business_date)
    arrived = [store_id for store_id in expected if store_id in found]
    return len(arrived) / len(expected) >= min_share
