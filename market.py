"""Shared input contract for the local single-partition replay."""
import argparse
from datetime import date, datetime, time, timezone
import math
from pathlib import Path

import pandas as pd

COLUMNS = ("ts_event", "publisher_id", "ask_px_00", "ask_sz_00")
START, END = time(13, 36, 32), time(13, 45, 14)
TOPIC = "mock_l1_stream"
BROKER = "localhost:9092"
MAX_ROWS = 500_000


def options():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--publishers", nargs="+", type=int, required=True)
    args = parser.parse_args()
    allowed = frozenset(args.publishers)
    if not 3 <= len(allowed) <= 64 or not all(1 <= p <= 65535 for p in allowed):
        parser.error("Supply 3 to 64 distinct publisher IDs in 1..65535")
    return args.date, allowed


def validate(record, day, allowed):
    if not isinstance(record, dict) or record.keys() != set(COLUMNS):
        raise ValueError("Unexpected fields")
    publisher = record["publisher_id"]
    price, size, raw = record["ask_px_00"], record["ask_sz_00"], record["ts_event"]
    if type(publisher) is not int or publisher not in allowed:
        raise ValueError("Unknown publisher")
    if type(price) not in (int, float) or not 0 < price <= 1_000_000 or not math.isfinite(price):
        raise ValueError("Invalid ask")
    if type(size) is not int or not 0 <= size <= 10_000_000:
        raise ValueError("Invalid size")
    if not isinstance(raw, str) or not 19 <= len(raw) <= 40:
        raise ValueError("Invalid timestamp")
    ts = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if ts.tzinfo is not None:
        ts = ts.astimezone(timezone.utc).replace(tzinfo=None)
    if ts.date() != day or not START <= ts.time() <= END:
        raise ValueError("Wrong trading session")
    return ts


def load_session(day, allowed, path=Path("l1_day.csv")):
    if path.stat().st_size > 128 * 1024**2:
        raise ValueError("CSV exceeds 128 MiB")
    df = pd.read_csv(path, usecols=list(COLUMNS), nrows=MAX_ROWS + 1)
    if len(df) > MAX_ROWS:
        raise ValueError("CSV row limit exceeded")
    stamps = pd.to_datetime(df["ts_event"], utc=True, errors="raise", format="mixed")
    if stamps.isna().any() or not stamps.dt.date.eq(day).all() or not stamps.is_monotonic_increasing:
        raise ValueError("Expected one chronological UTC trading day")
    df["ts_event"] = stamps
    df = df.loc[stamps.dt.time.between(START, END)].copy()
    gaps = df.ts_event.diff().dt.total_seconds()
    if df.empty or gaps.gt(30).any():
        raise ValueError("Missing session or gap over 30 seconds")
    for row in df.itertuples(index=False):
        record = row._asdict()
        record["ts_event"] = row.ts_event.isoformat()
        validate(record, day, allowed)
    return df
