"""Row-by-row reader for kpi_5min.csv.

The file is streamed once, line by line, in binary mode. The reader does the
absolute minimum per line - split on commas, read the timestamp for the
watermark, hash the site for routing - and ships raw field lists to the
workers, which build the typed Row and run the detection. That keeps the
single reader off the critical path so the workers can actually parallelise.
"""
import zlib
from datetime import datetime, timezone
from typing import Iterator, List, NamedTuple

Fields = List[bytes]          # one line, split on commas: [seq, ts, cell, ...]


class Row(NamedTuple):
    seq: int        # ingest_seq - arrival order, increases down the file
    ts: int         # interval start, epoch seconds (UTC)
    cell: str       # cell_id, e.g. MH4471-2
    dl: int         # dl_bytes_total, running counter
    prb: float      # prb_util, or None when the value is empty
    rrc: int        # rrc_conn
    drop: int       # drop_calls
    att: int        # call_attempts
    avail: int      # avail_sec, 0..300


# ---------------------------------------------------------------- timestamps
_DAY_BASE = {}          # b"2026-12-07" -> epoch seconds of that UTC midnight


def ts_of(f: Fields) -> int:
    """b'2026-12-07T00:00:00Z' -> epoch seconds (UTC), ~10x faster than strptime."""
    day = f[1][:10]
    base = _DAY_BASE.get(day)
    if base is None:
        base = _DAY_BASE[day] = int(
            datetime.strptime(day.decode(), "%Y-%m-%d")
            .replace(tzinfo=timezone.utc).timestamp())
    b = f[1]
    return base + int(b[11:13]) * 3600 + int(b[14:16]) * 60 + int(b[17:19])


def site_bytes(f: Fields) -> bytes:
    """b'MH4471-2' -> b'MH4471' (the tower the three cells share)."""
    return f[2].rsplit(b"-", 1)[0]


def route(f: Fields, nworkers: int) -> int:
    """Worker index for a line: every cell of a site goes to the same worker."""
    return zlib.crc32(site_bytes(f)) % nworkers


# ------------------------------------------------------------------ parsing
_CELL_STR = {}          # bytes cell_id -> str cell_id (480 entries)


def parse_fields(f: Fields) -> Row:
    """Typed Row from raw fields. Called inside the worker, not the reader."""
    cell = _CELL_STR.get(f[2])
    if cell is None:
        cell = _CELL_STR[f[2]] = f[2].decode()
    prb = f[4]
    return Row(
        int(f[0]), ts_of(f), cell, int(f[3]),
        float(prb) if prb else None,
        int(f[5]), int(f[6]), int(f[7]), int(f[8]),
    )


def iter_fields(path: str) -> Iterator[Fields]:
    """Yield one split line at a time, in file (arrival) order. Never loads
    the file into memory; assumes the simple unquoted CSV this feed uses."""
    with open(path, "rb") as fh:
        next(fh)                       # header line: names, not data
        for line in fh:
            if line.strip():
                yield line.rstrip(b"\r\n").split(b",")
