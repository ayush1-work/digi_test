"""Orchestrator: streams kpi_5min.csv into N site-partitioned workers,
collects their results, and writes the console/answer JSON documents.

Usage:
    python -m pipeline --input data/kpi_5min.csv --workers 4 --out outputs
"""
import argparse
import csv
import json
import multiprocessing as mp
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .reader import iter_fields, route, ts_of
from .worker import worker_main, iso

HANDOVER_REF = "NOC-7359"
IST = timezone(timedelta(hours=5, minutes=30))
SLOT_SEC = 300
BATCH_ROWS = 4096

# The last night on record: 2026-12-08 22:00 IST -> end of data (05:25 IST).
NIGHT_START_UTC = int(datetime(2026, 12, 8, 16, 30, tzinfo=timezone.utc).timestamp())


def load_cells(path):
    """cells.csv -> per-cell metadata + routing/normalisation helpers."""
    meta, order, ratio_cells = {}, [], set()
    with open(path, newline="") as fh:
        for rec in csv.DictReader(fh):
            cell = rec["cell_id"]
            decomm = None
            if rec["decommissioned_at"].strip():
                decomm = int(datetime.strptime(
                    rec["decommissioned_at"].strip(), "%Y-%m-%dT%H:%M:%SZ"
                ).replace(tzinfo=timezone.utc).timestamp())
            meta[cell] = {
                "site": rec["site_id"],
                "vendor": rec["vendor"],
                "band": int(rec["band_mhz"]),
                "status": rec["status"],
                "decomm": decomm,
            }
            order.append(cell)
            # DATA WINS over the dictionary here: measurements show CHARLIE is
            # the vendor that sends a 0..1 ratio (max 0.995), not BRAVO.
            if rec["vendor"] == "CHARLIE":
                ratio_cells.add(cell)
    return meta, order, ratio_cells


def load_windows(path):
    """maintenance.csv: start_ist/end_ist are India time (UTC+05:30)."""
    windows = {}
    with open(path, newline="") as fh:
        for rec in csv.DictReader(fh):
            start = int(datetime.strptime(rec["start_ist"], "%Y-%m-%d %H:%M")
                        .replace(tzinfo=IST).timestamp())
            end = int(datetime.strptime(rec["end_ist"], "%Y-%m-%d %H:%M")
                      .replace(tzinfo=IST).timestamp())
            windows.setdefault(rec["site_id"], []).append(
                (start, end, rec["ticket"], rec["activity"]))
    return windows


def pad(arr, n):
    out = list(arr)
    if len(out) < n:
        out.extend([0] * (n - len(out)))
    return out


def main():
    ap = argparse.ArgumentParser(description="NOC-7359 streaming pipeline")
    ap.add_argument("--input", default="data/kpi_5min.csv")
    ap.add_argument("--cells", default="data/cells.csv")
    ap.add_argument("--maintenance", default="data/maintenance.csv")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--batch", type=int, default=BATCH_ROWS)
    ap.add_argument("--out", default="outputs")
    args = ap.parse_args()

    meta, order, ratio_cells = load_cells(args.cells)
    windows = load_windows(args.maintenance)

    # The first line fixes the grid origin; nothing else is read up-front.
    rows = iter_fields(args.input)
    first = next(rows)
    first_ts = ts_of(first)
    epoch0 = first_ts - first_ts % SLOT_SEC
    expected_slots = None  # known after streaming

    ctx = mp.get_context("fork" if os.name != "nt" else "spawn")
    out_q = ctx.Queue()
    queues = []
    procs = []
    for wid in range(args.workers):
        q = ctx.Queue(maxsize=16)
        queues.append(q)
        p = ctx.Process(target=worker_main,
                        args=(wid, q, out_q, meta, windows, epoch0, ratio_cells),
                        daemon=True)
        p.start()
        procs.append(p)

    # --- stream the feed (line by line, batched per owning worker) -----------
    n = args.workers
    buffers = [[] for _ in range(n)]
    wm = first_ts
    rows_read = 1
    buffers[route(first, n)].append(first)

    t0 = time.perf_counter()
    late_rows = 0
    max_lateness = 0
    for fields in rows:
        rows_read += 1
        t = ts_of(fields)
        if t > wm:
            wm = t
        d = wm - t                      # 0 for the fresh frontier, >0 if late (R2)
        if d > 0:
            late_rows += 1
            if d > max_lateness:
                max_lateness = d
        wi = route(fields, n)
        buf = buffers[wi]
        buf.append(fields)
        if len(buf) >= args.batch:
            queues[wi].put((wm, buf))
            buffers[wi] = []
    expected_slots = (wm - epoch0) // SLOT_SEC + 1
    for wi, buf in enumerate(buffers):
        if buf:
            queues[wi].put((wm, buf))
        queues[wi].put(("EOF", expected_slots))

    # --- collect ------------------------------------------------------------
    results = [out_q.get(timeout=600) for _ in range(args.workers)]
    wall = time.perf_counter() - t0
    for p in procs:
        p.join(timeout=10)

    # --- assemble -----------------------------------------------------------
    agg = {
        "rows_in": 0, "dup_dropped": 0, "out_of_order": 0,
        "total_bytes": 0, "day1_bytes": 0, "day2_bytes": 0,
        "prb_sum": 0.0, "prb_n": 0,
    }
    incidents, sleepers = [], []
    vol_final, st_final = {}, {}
    for res in results:
        for k in agg:
            agg[k] += res[k]
        incidents.extend(res["incidents"])
        sleepers.extend(res["sleepers"])
        vol_final.update(res["vol_mb"])
        st_final.update(res["status"])
    incidents.sort(key=lambda x: x["start"])
    for i, inc in enumerate(incidents, 1):
        inc["incident_id"] = f"INC-{i:03d}"
    sleepers.sort(key=lambda s: s["windows"][0]["start_utc"])

    # status grids for every known cell, padded to the full 576 slots
    cells_out = []
    missing = retired = present = 0
    for cell in order:
        st = pad(st_final.get(cell, []), expected_slots)
        vo = pad(vol_final.get(cell, []), expected_slots)
        missing += st.count(0)
        retired += st.count(3)
        present += st.count(1) + st.count(2)
        cells_out.append({
            "cell_id": cell,
            "site_id": meta[cell]["site"],
            "vendor": meta[cell]["vendor"],
            "status": st,
            "vol_mb": [round(x, 1) for x in vo],
        })

    # --- derived numbers ----------------------------------------------------
    total_gb = agg["total_bytes"] / 1e9
    prb_avg = agg["prb_sum"] / agg["prb_n"] if agg["prb_n"] else None
    planned = [i for i in incidents if i["planned"]]
    unplanned = [i for i in incidents if not i["planned"]]
    night = [i for i in incidents if i["end"] > NIGHT_START_UTC]
    night_unplanned = [i for i in night if not i["planned"]]

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    def dump(name, doc):
        doc["handover_ref"] = HANDOVER_REF
        (out / name).write_text(json.dumps(doc, indent=1))

    dump("summary.json", {
        "generated_at": iso(int(time.time())),
        "workers": args.workers,
        "rows_read": rows_read,
        "distinct_readings": rows_read - agg["dup_dropped"],
        "duplicates_dropped": agg["dup_dropped"],
        "late_rows": late_rows,
        "max_lateness_hours": round(max_lateness / 3600, 2),
        "out_of_order_rows": agg["out_of_order"],
        "expected_grid": len(order) * expected_slots,
        "present_readings": present,
        "missing_intervals": missing,
        "retired_intervals": retired,
        "total_traffic_gb": round(total_gb, 1),
        "day1_traffic_gb": round(agg["day1_bytes"] / 1e9, 1),
        "day2_traffic_gb": round(agg["day2_bytes"] / 1e9, 1),
        "mean_prb_pct": round(prb_avg, 2) if prb_avg is not None else None,
        "prb_samples": agg["prb_n"],
        "cells": len(order),
        "sites": len({m["site"] for m in meta.values()}),
        "incidents_total": len(incidents),
        "incidents_planned": len(planned),
        "incidents_unplanned": len(unplanned),
        "sleeping_cells": len(sleepers),
        "interval_utc": [iso(epoch0), iso(wm)],
    })

    dump("incidents.json", {"incidents": [
        {k: v for k, v in inc.items() if k not in ("start", "end")} for inc in incidents]})
    dump("sleepers.json", {"sleeping_cells": sleepers})
    dump("map.json", {
        "epoch0": epoch0, "slot_sec": SLOT_SEC, "nslots": expected_slots,
        "day_split_slot": 288,
        "cells": cells_out,
    })
    dump("answers.json", {"answers": [
        {"id": "A1", "question": "Total traffic the network carried in 48h (GB)",
         "answer": round(total_gb, 1),
         "evidence": "sum of per-cell counter diffs per R3; restarts add the "
                     "post-restart reading; first reading per cell = 0"},
        {"id": "A2", "question": "Total incidents (R5, site-merged)",
         "answer": len(incidents),
         "evidence": ">=2 consecutive down intervals per cell; overlapping runs "
                     "on one site count once"},
        {"id": "A3", "question": "Unplanned incidents (R6)",
         "answer": len(unplanned),
         "evidence": "not fully inside any approved window (IST converted to UTC)"},
        {"id": "A4", "question": "Planned incidents (R6)",
         "answer": len(planned),
         "evidence": "; ".join(f"{i['site']} in {i['ticket']}" for i in planned)},
        {"id": "A5", "question": "Sleeping-cell suspects (available, no traffic "
                                 "when normally busy)",
         "answer": len(sleepers),
         "evidence": ", ".join(s["cell_id"] for s in sleepers)},
        {"id": "A6", "question": "What broke last night (2026-12-08 22:00 IST "
                                 "onwards)",
         "answer": len(night),
         "evidence": "; ".join(
             f"{i['incident_id']} {i['site']} "
             f"{'UNPLANNED' if not i['planned'] else 'planned'} "
             f"{i['duration_min']}min {i['start_ist']}" for i in night)
             or "nothing"},
        {"id": "A7", "question": "Mean PRB utilisation (%)",
         "answer": round(prb_avg, 2) if prb_avg is not None else None,
         "evidence": f"{agg['prb_n']} samples, empty values excluded (R7), "
                     "CHARLIE ratios x100 (data beats dictionary)"},
    ]})

    metrics = {
        "workers": args.workers,
        "batch_rows": args.batch,
        "rows_read": rows_read,
        "wall_seconds": round(wall, 2),
        "rows_per_second": round(rows_read / wall, 1),
    }
    dump(f"metrics_{args.workers}w.json", metrics)

    print(f"[pipeline] workers={args.workers} rows={rows_read} "
          f"wall={wall:.2f}s rate={rows_read / wall:,.0f} rows/s")
    print(f"[pipeline] traffic={total_gb:,.1f} GB  incidents={len(incidents)} "
          f"(planned {len(planned)}/unplanned {len(unplanned)})  "
          f"sleepers={len(sleepers)}  dups={agg['dup_dropped']}  "
          f"missing={missing}  out_of_order={agg['out_of_order']}")
    assert agg["out_of_order"] == 0, "watermark violated - a row arrived after flush"


if __name__ == "__main__":
    main()
