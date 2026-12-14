"""Worker process: owns a partition of sites and turns their rows into
deduplicated readings, traffic volumes, incidents and sleeping-cell evidence.

Partitioning
------------
Every site (and therefore all 3 of its cells) is routed to exactly one worker
by hash(site). One worker owns all state for its sites, so no locking is
needed anywhere.

Ordering & late rows (R1/R2)
----------------------------
The reader streams batches with a watermark = freshest interval seen so far.
An interval is flushed (finalised) only once the watermark passes its start
+ 2h, which is the maximum lateness R2 allows. By then every duplicate for
that (cell, interval) has arrived, so keeping the highest ingest_seq (R1)
is safe. Rows that somehow arrive after their interval was flushed are
counted in `out_of_order` (asserted 0 on this dataset).

Traffic (R3)  : diff against the cell's previous reading in time order;
                a lower reading means restart -> volume = reading itself;
                the first reading of a cell counts as zero.
Down (R4)     : avail_sec == 0 only.
Incidents(R5) : >= 2 consecutive down intervals (5-min adjacency) per cell,
                then overlapping runs on one site merge into one incident.
Planned (R6)  : merged incident fully inside an approved window (IST -> UTC).
Sleepers      : own method - see detect_sleepers().

Memory
------
Only fixed-size per-cell aggregates are kept (a few MB), never raw rows.
"""
from array import array
from datetime import datetime, timezone

from .reader import parse_fields

# --- tuning constants (documented in README) --------------------------------
MAX_LATENESS_SEC = 2 * 3600      # R2: a row arrives at most 2h after its interval
DAY_SEC = 24 * 3600              # day 1 / day 2 split of the 48h window
SLOT_SEC = 300                   # 5-minute slots
QUIET_BASELINE_MIN = 10_000_000  # 10 MB per slot: "normally busy" on day 1
QUIET_MIN_SLOTS = 6              # >= 30 min of quiet to be a suspect
QUIET_GAP_SLOTS = 2              # merge quiet windows separated by <= 2 slots


def iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ist(epoch: int) -> str:
    from datetime import timedelta
    return datetime.fromtimestamp(epoch, tz=timezone.utc).replace(
        tzinfo=timezone.utc).astimezone(
        timezone(timedelta(hours=5, minutes=30))
    ).strftime("%Y-%m-%d %H:%M IST")


class WorkerState:
    """All per-partition state. One instance per worker process."""

    def __init__(self, wid, cells_meta, windows, epoch0, vendor_ratio_cells,
                 min_down=2, retain=False):
        self.wid = wid
        self.meta = cells_meta            # cell -> {site, vendor, decomm_epoch}
        self.windows = windows            # site -> [(ws_epoch, we_epoch, ticket)]
        self.epoch0 = epoch0
        self.day1_end = epoch0 + DAY_SEC
        self.ratio_cells = vendor_ratio_cells  # cells whose prb is a 0..1 ratio (x100)
        self.min_down = min_down          # R5 threshold (change request: 2 -> 3)
        self.retain = retain              # keep raw readings for late merges

        # interval watermark buffer: ts -> {cell: row}  (max ingest_seq wins)
        self.pending = {}

        # per-cell state
        self.prev_dl = {}                 # cell -> last dl counter (time order)
        self.base_sum = {}                # cell -> array('d') per slot-of-day (day 1)
        self.base_cnt = {}
        self.quiet = {}                   # cell -> set of quiet day-2 slots
        self.vol_mb = {}                  # cell -> array('f') slot -> MB (display)
        self.status = {}                  # cell -> array('b') 0 missing 1 ok 2 down
        self.runs = {}                    # cell -> active down run dict
        self.site_runs = {}               # site -> [finished runs with n>=min_down]
        # raw readings kept per slot so late rows can be merged in-place
        # without re-reading the feed (change request):
        self.dl_arr = {}                  # cell -> array('q') running counter
        self.seq_arr = {}                 # cell -> array('q') ingest_seq of kept row
        self.prb_arr = {}                 # cell -> array('f') raw prb, -1 = empty
        self.rrc_arr = {}                 # cell -> array('h') rrc_conn
        self.avail_arr = {}               # cell -> array('H') avail_sec

        # counters
        self.rows_in = 0
        self.dup_dropped = 0
        self.out_of_order = 0
        self.total_bytes = 0
        self.day1_bytes = 0
        self.day2_bytes = 0
        self.prb_sum = 0.0                # normalised to percent, empties excluded
        self.prb_n = 0
        self.expected_slots = None        # full grid width, sent with the EOF tag
        self.nslots = 0

        # sleeping-cell evidence accumulators (over quiet slots only)
        self.q_prb = {}                   # cell -> [sum, n]
        self.q_rrc = {}

        # change-request counters (late file merge)
        self.late = {"rows": 0, "filled": 0, "replaced": 0,
                     "ignored": 0, "after_decomm": 0, "unknown_cell": 0,
                     "out_of_grid": 0}

    # ------------------------------------------------------------------ utils
    def _slot(self, ts):
        return (ts - self.epoch0) // SLOT_SEC

    def _grow(self, cell, slot):
        need = slot + 1
        if cell not in self.vol_mb:
            self.vol_mb[cell] = array("f")
            self.status[cell] = array("b")
            if self.retain:
                self.dl_arr[cell] = array("q")
                self.seq_arr[cell] = array("q")
                self.prb_arr[cell] = array("f")
                self.rrc_arr[cell] = array("h")
                self.avail_arr[cell] = array("H")
        v = self.vol_mb[cell]
        if need > self.nslots:
            self.nslots = need
        if slot < len(v):
            return                                  # common case: already grown
        specs = [(v, "f", 4), (self.status[cell], "b", 1)]
        if self.retain:
            specs += [(self.dl_arr[cell], "q", 8), (self.seq_arr[cell], "q", 8),
                      (self.prb_arr[cell], "f", 4), (self.rrc_arr[cell], "h", 2),
                      (self.avail_arr[cell], "H", 2)]
        for arr, tc, size in specs:
            if len(arr) < need:
                arr.extend(type(arr)(tc, bytes(size * (need - len(arr)))))

    # ---------------------------------------------------------------- ingest
    def ingest(self, watermark, batch):
        """Parse a batch of raw lines, buffer them, then finalise every
        interval older than 2h (the R2 lateness bound)."""
        for f in batch:
            r = parse_fields(f)
            self.rows_in += 1
            bucket = self.pending.get(r.ts)
            if bucket is None:
                bucket = self.pending[r.ts] = {}
            old = bucket.get(r.cell)
            if old is None:
                bucket[r.cell] = r
            else:
                # R1: one reading per cell per interval, highest ingest_seq wins
                self.dup_dropped += 1
                if r.seq > old.seq:
                    bucket[r.cell] = r
        # flush intervals the watermark has closed off
        cutoff = watermark - MAX_LATENESS_SEC
        while True:
            oldest = min(self.pending) if self.pending else None
            if oldest is None or oldest > cutoff:
                break
            self.flush_interval(oldest)

    def flush_interval(self, ts):
        bucket = self.pending.pop(ts)
        for cell, r in bucket.items():
            if ts < self.epoch0:
                self.out_of_order += 1
                continue
            self.on_row(ts, cell, r)

    def flush_all(self):
        for ts in sorted(self.pending):
            self.flush_interval(ts)
        self.pending.clear()

    # ------------------------------------------------------------ per reading
    def on_row(self, ts, cell, r):
        meta = self.meta.get(cell)
        if meta is None:                      # row for an unknown cell: skip
            return
        slot = self._slot(ts)
        self._grow(cell, slot)
        vol_grid, st_grid = self.vol_mb[cell], self.status[cell]

        # --- R4: down only when avail_sec == 0
        down = r.avail == 0
        st_grid[slot] = 2 if down else 1
        if self.retain:
            # keep the raw reading per slot (needed for in-place late merges)
            self.dl_arr[cell][slot] = r.dl
            self.seq_arr[cell][slot] = r.seq
            self.prb_arr[cell][slot] = r.prb if r.prb is not None else -1.0
            self.rrc_arr[cell][slot] = r.rrc
            self.avail_arr[cell][slot] = r.avail

        # --- R3: traffic from the running counter
        prev = self.prev_dl.get(cell)
        if prev is None:
            vol = 0                                   # first reading counts as zero
        elif r.dl < prev:
            vol = r.dl                                # counter dropped -> restart
        else:
            vol = r.dl - prev
        self.prev_dl[cell] = r.dl
        vol_grid[slot] = vol / 1_000_000.0            # MB, for the console map
        self.total_bytes += vol
        if ts < self.day1_end:
            self.day1_bytes += vol
        else:
            self.day2_bytes += vol

        # --- R5: consecutive-down runs
        run = self.runs.get(cell)
        if down:
            if run is not None and run["end"] == ts - SLOT_SEC:
                run["end"] = ts
                run["n"] += 1
            else:
                if run is not None:
                    self.close_run(cell)
                self.runs[cell] = {"cell": cell, "site": meta["site"],
                                   "start": ts, "end": ts, "n": 1}
        elif run is not None:
            self.close_run(cell)

        # --- PRB (R7): percentages 0..100, empties left out of the average
        if r.prb is not None:
            prb = r.prb * 100.0 if cell in self.ratio_cells else r.prb
            self.prb_sum += prb
            self.prb_n += 1

        # --- sleeping-cell evidence: day 1 builds the baseline, day 2 tests it
        if ts < self.day1_end:
            sod = (ts - self.epoch0) % DAY_SEC // SLOT_SEC   # slot of day 0..287
            bs = self.base_sum.get(cell)
            bc = self.base_cnt.get(cell)
            if bs is None:
                bs = self.base_sum[cell] = array("d", bytes(8 * 288))
                bc = self.base_cnt[cell] = array("h", bytes(2 * 288))
            bs[sod] += vol
            bc[sod] += 1
        elif meta["decomm"] is None:            # a retired cell's silence is expected
            sod = (ts - self.epoch0) % DAY_SEC // SLOT_SEC
            bs = self.base_sum.get(cell)
            bc = self.base_cnt.get(cell)
            if (bs is not None and bc is not None and bc[sod] > 0
                    and r.avail > 0 and vol == 0
                    and bs[sod] / bc[sod] >= QUIET_BASELINE_MIN):
                self.quiet.setdefault(cell, set()).add(slot)
                qp = self.q_prb.setdefault(cell, [0.0, 0])
                qr = self.q_rrc.setdefault(cell, [0, 0])
                if r.prb is not None:
                    qp[0] += r.prb * 100.0 if cell in self.ratio_cells else r.prb
                    qp[1] += 1
                qr[0] += r.rrc
                qr[1] += 1

    def close_run(self, cell):
        run = self.runs.pop(cell)
        # R5: a single red square is not an incident; the change request
        # raises the bar from 2 to 3 consecutive down intervals
        if run["n"] >= self.min_down:
            self.site_runs.setdefault(run["site"], []).append(run)

    # -------------------------------------------------------------- finalise
    # -------------------------------------------------------- change request
    def finish_stream(self, expected_slots):
        """EOF from the reader: finalise the main feed, but keep the worker
        alive - the late batch may still arrive (change request)."""
        self.flush_all()
        for cell in list(self.runs):
            self.close_run(cell)
        self.expected_slots = expected_slots
        # full grid width, so trailing silence can be classified
        for cell in self.vol_mb:
            v, s = self.vol_mb[cell], self.status[cell]
            if len(v) < expected_slots:
                v.extend(array("f", bytes(4 * (expected_slots - len(v)))))
                s.extend(array("b", bytes(expected_slots - len(s))))
            if self.retain:
                for arr, tc, size in ((self.dl_arr[cell], "q", 8),
                                      (self.seq_arr[cell], "q", 8),
                                      (self.prb_arr[cell], "f", 4),
                                      (self.rrc_arr[cell], "h", 2),
                                      (self.avail_arr[cell], "H", 2)):
                    if len(arr) < expected_slots:
                        arr.extend(type(arr)(tc, bytes(size * (expected_slots - len(arr)))))
        # decommissioned cells: silence after decommissioned_at is expected
        for cell, meta in self.meta.items():
            if meta["decomm"] is None:
                continue
            grid = self.status.get(cell)
            if grid is None:
                continue
            first_retired = (meta["decomm"] - self.epoch0) // SLOT_SEC
            for slot in range(max(0, first_retired), len(grid)):
                if grid[slot] == 0:
                    grid[slot] = 3

    def _cell_totals(self, cell):
        """(bytes, day1, day2, prb_sum, prb_n) derived from the kept readings."""
        st = self.status[cell]
        dl = self.dl_arr[cell]
        prb = self.prb_arr[cell]
        ratio = cell in self.ratio_cells
        total = d1 = d2 = 0
        psum = pn = 0
        prev = None
        for s in range(len(st)):
            if st[s] not in (1, 2):
                continue
            d = dl[s]
            if prev is None:
                v = 0
            elif d < prev:
                v = d
            else:
                v = d - prev
            prev = d
            total += v
            if s < 288:
                d1 += v
            else:
                d2 += v
            p = prb[s]
            if p >= 0:
                psum += p * 100.0 if ratio else p
                pn += 1
        return total, d1, d2, psum, pn

    def _write_reading(self, cell, slot, r):
        self._grow(cell, slot)
        self.status[cell][slot] = 2 if r.avail == 0 else 1
        self.dl_arr[cell][slot] = r.dl
        self.seq_arr[cell][slot] = r.seq
        self.prb_arr[cell][slot] = r.prb if r.prb is not None else -1.0
        self.rrc_arr[cell][slot] = r.rrc
        self.avail_arr[cell][slot] = r.avail

    def apply_late(self, batch):
        """Merge a late row batch in place (R1: highest ingest_seq wins).

        Late rows are >2h old, so the watermark has long closed their
        intervals. Instead of re-reading the feed we keep every raw reading
        per slot: a late row either fills a gap or replaces the kept reading,
        then only the touched cells are recomputed from their own arrays.
        """
        assert self.retain, "late merge requires --late (raw retention on)"
        by_cell = {}
        for f in batch:
            r = parse_fields(f)
            self.late["rows"] += 1
            meta = self.meta.get(r.cell)
            if meta is None:
                self.late["unknown_cell"] += 1
                continue
            slot = (r.ts - self.epoch0) // SLOT_SEC
            if slot < 0 or (self.expected_slots and slot >= self.expected_slots):
                self.late["out_of_grid"] += 1
                continue
            if meta["decomm"] is not None and r.ts >= meta["decomm"]:
                # dictionary: silence after decommissioned_at is expected
                self.late["after_decomm"] += 1
                continue
            by_cell.setdefault(r.cell, []).append((slot, r))

        for cell, items in by_cell.items():
            if cell not in self.status:      # never seen in the main feed
                self._grow(cell, 0)
            old = self._cell_totals(cell)
            for slot, r in items:
                st = self.status[cell][slot] if slot < len(self.status[cell]) else 0
                if st in (1, 2):                      # reading already kept
                    if r.seq > self.seq_arr[cell][slot]:
                        self._write_reading(cell, slot, r)
                        self.late["replaced"] += 1
                    else:
                        self.late["ignored"] += 1
                else:                                 # gap -> fill it
                    self._write_reading(cell, slot, r)
                    self.late["filled"] += 1
            self._recompute_cell(cell, old)

    def _recompute_cell(self, cell, old_totals):
        """Rebuild one cell from its arrays after late rows changed it."""
        meta = self.meta[cell]
        site = meta["site"]
        # 1. drop this cell's previous runs everywhere they were recorded
        self.runs.pop(cell, None)
        if site in self.site_runs:
            self.site_runs[site] = [x for x in self.site_runs[site]
                                    if x["cell"] != cell]
        # 2. clear derived state for this cell
        self.base_sum[cell] = array("d", bytes(8 * 288))
        self.base_cnt[cell] = array("h", bytes(2 * 288))
        self.quiet.pop(cell, None)
        self.q_prb.pop(cell, None)
        self.q_rrc.pop(cell, None)

        # 3. rebuild traffic (R3), baseline/quiet (sleepers) and down runs (R5)
        st, dl, prb, rrc, av = (self.status[cell], self.dl_arr[cell],
                                self.prb_arr[cell], self.rrc_arr[cell],
                                self.avail_arr[cell])
        ratio = cell in self.ratio_cells
        total = d1 = d2 = 0
        psum = pn = 0
        prev = None
        run_start = None
        for s in range(len(st)):
            if st[s] in (1, 2):
                d = dl[s]
                if prev is None:
                    v = 0
                elif d < prev:
                    v = d
                else:
                    v = d - prev
                prev = d
                self.vol_mb[cell][s] = v / 1_000_000.0
                total += v
                p = prb[s]
                if p >= 0:
                    pnorm = p * 100.0 if ratio else p
                    psum += pnorm
                    pn += 1
                if s < 288:                                   # day 1: baseline
                    d1 += v
                    self.base_sum[cell][s] += v
                    self.base_cnt[cell][s] += 1
                else:                                         # day 2: test it
                    d2 += v
                    sod = s % 288
                    bc = self.base_cnt[cell][sod]
                    if (bc > 0 and av[s] > 0 and v == 0
                            and self.base_sum[cell][sod] / bc >= QUIET_BASELINE_MIN):
                        self.quiet.setdefault(cell, set()).add(s)
                        qp = self.q_prb.setdefault(cell, [0.0, 0])
                        qr = self.q_rrc.setdefault(cell, [0, 0])
                        if p >= 0:
                            qp[0] += p * 100.0 if ratio else p
                            qp[1] += 1
                        qr[0] += rrc[s]
                        qr[1] += 1
            # down runs: consecutive down slots, threshold min_down
            if st[s] == 2:
                if run_start is None:
                    run_start = s
            elif run_start is not None:
                self._emit_run(cell, run_start, s - 1)
                run_start = None
        if run_start is not None:
            self._emit_run(cell, run_start, len(st) - 1)

        # 4. swap global aggregates by the delta
        self.total_bytes += total - old_totals[0]
        self.day1_bytes += d1 - old_totals[1]
        self.day2_bytes += d2 - old_totals[2]
        self.prb_sum += psum - old_totals[3]
        self.prb_n += pn - old_totals[4]

    def _emit_run(self, cell, slot0, slot1):
        n = slot1 - slot0 + 1
        if n < self.min_down:
            return
        self.site_runs.setdefault(self.meta[cell]["site"], []).append({
            "cell": cell, "site": self.meta[cell]["site"],
            "start": self.epoch0 + slot0 * SLOT_SEC,
            "end": self.epoch0 + slot1 * SLOT_SEC, "n": n})

    def detect_incidents(self):
        """R5 merge (overlapping runs on a site -> one incident) + R6 planned."""
        incidents = []
        for site, runs in self.site_runs.items():
            runs.sort(key=lambda x: x["start"])
            cur = None
            for run in runs:
                start, end = run["start"], run["end"] + SLOT_SEC  # outage covers its slot
                if cur is not None and start < cur["end"]:
                    cur["end"] = max(cur["end"], end)
                    cur["cells"].append(run["cell"])
                    cur["cell_runs"].append(
                        {"cell": run["cell"], "start": iso(run["start"]),
                         "end": iso(run["end"]), "intervals": run["n"]})
                else:
                    if cur is not None:
                        incidents.append(cur)
                    cur = {"site": site, "start": start, "end": end,
                           "cells": [run["cell"]],
                           "cell_runs": [{"cell": run["cell"], "start": iso(run["start"]),
                                          "end": iso(run["end"]), "intervals": run["n"]}]}
            if cur is not None:
                incidents.append(cur)

        for inc in incidents:
            inc["planned"] = False
            inc["ticket"] = None
            for ws, we, ticket, _activity in self.windows.get(inc["site"], []):
                if inc["start"] >= ws and inc["end"] <= we:   # R6: fully inside
                    inc["planned"] = True
                    inc["ticket"] = ticket
                    break
            inc["start_utc"] = iso(inc["start"])
            inc["end_utc"] = iso(inc["end"])
            inc["start_ist"] = ist(inc["start"])
            inc["end_ist"] = ist(inc["end"])
            inc["duration_min"] = int((inc["end"] - inc["start"]) / 60)
            inc["cells"] = sorted(set(inc["cells"]))
        incidents.sort(key=lambda x: x["start"])
        return incidents

    def detect_sleepers(self):
        """Available, but no traffic at slots where day 1 was normally busy.

        Quiet day-2 slots (baseline >= 10 MB, avail_sec > 0, volume == 0) are
        merged into windows allowing <= 2 missing slots between them. A window
        needs >= 6 quiet slots (30 min). A cell that is quiet at the same time
        every day never qualifies, because day 1 sets the baseline.
        """
        sleepers = []
        for cell, slots in self.quiet.items():
            slots = sorted(slots)
            windows, cur = [], [slots[0], slots[0], 1]   # [first, last, quiet_n]
            for s in slots[1:]:
                if s - cur[1] <= QUIET_GAP_SLOTS + 1:
                    cur[1] = s
                    cur[2] += 1
                else:
                    windows.append(cur)
                    cur = [s, s, 1]
            windows.append(cur)
            windows = [w for w in windows if w[2] >= QUIET_MIN_SLOTS]
            if not windows:
                continue
            meta = self.meta[cell]
            out_w, day1_exp, day2_obs = [], 0.0, 0.0
            for first, last, quiet_n in windows:
                exp = obs = 0.0
                bs, bc = self.base_sum[cell], self.base_cnt[cell]
                for slot in range(first, last + 1):
                    sod = slot % 288
                    if bc[sod] > 0:
                        exp += bs[sod] / bc[sod]
                    obs += self.vol_mb[cell][slot] * 1_000_000.0
                day1_exp += exp
                day2_obs += obs
                t0 = self.epoch0 + first * SLOT_SEC
                t1 = self.epoch0 + (last + 1) * SLOT_SEC
                out_w.append({
                    "start_utc": iso(t0), "end_utc": iso(t1),
                    "start_ist": ist(t0), "end_ist": ist(t1),
                    "quiet_slots": quiet_n,
                    "span_slots": last - first + 1,
                    "day1_expected_gb": round(exp / 1e9, 2),
                    "day2_observed_gb": round(obs / 1e9, 3),
                })
            qp = self.q_prb.get(cell, [0.0, 0])
            qr = self.q_rrc.get(cell, [0, 0])
            sleepers.append({
                "cell_id": cell, "site_id": meta["site"], "vendor": meta["vendor"],
                "band_mhz": meta["band"],
                "windows": out_w,
                "day1_expected_gb": round(day1_exp / 1e9, 2),
                "day2_observed_gb": round(day2_obs / 1e9, 3),
                "mean_prb_pct": round(qp[0] / qp[1], 2) if qp[1] else None,
                "mean_rrc_conn": round(qr[0] / qr[1], 1) if qr[1] else None,
                "evidence": ("available (avail_sec > 0), zero traffic in "
                             f"{sum(w['quiet_slots'] for w in out_w)} slots where the "
                             "same slots on day 1 carried traffic"),
            })
        sleepers.sort(key=lambda s: s["windows"][0]["start_utc"])
        return sleepers

    def result(self):
        # main-feed finalisation happened at EOF (finish_stream); late rows
        # were merged in place by apply_late. Nothing left to flush.
        assert not self.pending, "rows arrived after DONE"
        return {
            "wid": self.wid,
            "rows_in": self.rows_in,
            "dup_dropped": self.dup_dropped,
            "out_of_order": self.out_of_order,
            "late": dict(self.late),
            "total_bytes": self.total_bytes,
            "day1_bytes": self.day1_bytes,
            "day2_bytes": self.day2_bytes,
            "prb_sum": self.prb_sum,
            "prb_n": self.prb_n,
            "incidents": self.detect_incidents(),
            "sleepers": self.detect_sleepers(),
            "vol_mb": self.vol_mb,
            "status": self.status,
            "nslots": self.nslots,
        }


def worker_main(wid, in_q, out_q, cells_meta, windows, epoch0, ratio_cells,
                min_down=2, retain=False):
    """Process entry point. Message protocol:

    ("ROWS", watermark, batch)  normal feed lines, watermarked
    ("EOF", grid_width)         main feed over: flush, pad, classify silence
    ("LATE", batch)             change-request rows: merge in place (R1)
    ("DONE",)                   finalise and return the result document
    """
    st = WorkerState(wid, cells_meta, windows, epoch0, ratio_cells,
                     min_down, retain)
    while True:
        msg = in_q.get()
        tag = msg[0]
        if tag == "ROWS":
            st.ingest(msg[1], msg[2])
        elif tag == "EOF":
            st.finish_stream(msg[1])
        elif tag == "LATE":
            st.apply_late(msg[1])
        elif tag == "DONE":
            out_q.put(st.result())
            return
