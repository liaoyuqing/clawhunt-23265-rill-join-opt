#!/usr/bin/env python3
"""Independent reference oracle for the Rill join semantics.

This module deliberately shares no code with the Rust engine. It is used by the
verification harness to compute expected join rows and counters from an input
event stream, and can be run as a CLI to materialise expected output files.
"""

import argparse
import json
import sys


def parse_canonical(line):
    """Parse one canonical event line produced by `rill gen`.

    Canonical layout: {"s":"o","p":1,"q":0,"t":1700000000000,"k":51,"a":105517}
    """
    if len(line) < 40 or line[0] != "{" or line[6] not in "op":
        raise ValueError("not a canonical event line: " + line[:80])
    body = line[13:-1]
    vals = body.split(",")
    if len(vals) != 5:
        raise ValueError("unexpected field count: " + line[:80])
    p = int(vals[0])
    q = int(vals[1][4:])
    t = int(vals[2][4:])
    k = int(vals[3][4:])
    a = int(vals[4][4:])
    side = 0 if line[6] == "o" else 1
    return side, p, q, t, k, a


def run_stream(lines, partitions=3, window_ms=30000, lateness_ms=5000, keep_rows=True):
    """Run the specified windowed join over an iterable of canonical event lines."""
    neg = -(1 << 62)
    wm = [neg] * partitions
    last_seq = [-1] * partitions
    late_by = [0] * partitions
    counters = {
        "events_read": 0,
        "duplicates": 0,
        "late_dropped": 0,
        "join_rows": 0,
        "unmatched_orders": 0,
        "unmatched_payments": 0,
    }
    groups = {}
    open_windows = [dict() for _ in range(partitions)]
    rows = []

    def close_window(p, w):
        keys = open_windows[p].pop(w)
        for k in keys:
            os_, oc, pc, oa, pa = groups.pop((w, p, k))
            if oc > 0 and pc > 0:
                counters["join_rows"] += 1
                if keep_rows:
                    rows.append((w, k, p, os_, oc, pc, oa, pa))
            elif oc > 0:
                counters["unmatched_orders"] += 1
            elif pc > 0:
                counters["unmatched_payments"] += 1

    def close_upto(p, upto):
        w = wm[p]
        if w < upto:
            w = upto
        windows = open_windows[p]
        if not windows:
            return
        ready = [win for win in windows if win <= upto]
        if ready:
            ready.sort()
            for win in ready:
                close_window(p, win)

    for line in lines:
        counters["events_read"] += 1
        side, p, q, t, k, a = parse_canonical(line)
        if p >= partitions:
            raise ValueError("partition out of range: %d" % p)
        if q <= last_seq[p]:
            counters["duplicates"] += 1
            continue
        last_seq[p] = q
        if t < wm[p]:
            counters["late_dropped"] += 1
            late_by[p] += 1
            continue
        cand = t - lateness_ms
        if cand > wm[p]:
            wm[p] = cand
        w = (t // window_ms + 1) * window_ms
        key = (w, p, k)
        g = groups.get(key)
        if g is None:
            g = [0, 0, 0, 0, 0]
            groups[key] = g
            windows = open_windows[p]
            keys = windows.get(w)
            if keys is None:
                keys = []
                windows[w] = keys
            keys.append(k)
        if side == 0:
            if g[1] == 0 or q < g[0]:
                g[0] = q
            g[1] += 1
            g[3] += a
        else:
            g[2] += 1
            g[4] += a
        close_upto(p, wm[p])

    for p in range(partitions):
        for win in sorted(open_windows[p]):
            close_window(p, win)
    rows.sort(key=lambda r: (r[0], r[1], r[3], r[2]))
    counters["late_by_partition"] = late_by
    return counters, rows


def format_row(r):
    w, k, p, os_, oc, pc, oa, pa = r
    return '{"w":%d,"k":%d,"p":%d,"os":%d,"oc":%d,"pc":%d,"oa":%d,"pa":%d}\n' % (
        w,
        k,
        p,
        os_,
        oc,
        pc,
        oa,
        pa,
    )


def main():
    ap = argparse.ArgumentParser(description="Rill independent oracle")
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", default=None)
    ap.add_argument("--counters", default=None)
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--window-ms", type=int, default=30000)
    ap.add_argument("--lateness-ms", type=int, default=5000)
    args = ap.parse_args()
    with open(args.input, "r", encoding="utf-8") as f:
        lines = [ln.rstrip("\n").rstrip("\r") for ln in f if ln.strip()]
    counters, rows = run_stream(
        lines,
        partitions=args.partitions,
        window_ms=args.window_ms,
        lateness_ms=args.lateness_ms,
        keep_rows=args.output is not None,
    )
    if args.output is not None:
        with open(args.output, "w", encoding="utf-8") as out:
            for r in rows:
                out.write(format_row(r))
    if args.counters is not None:
        with open(args.counters, "w", encoding="utf-8") as f:
            json.dump(counters, f, sort_keys=True)
            f.write("\n")
    print(json.dumps({"events_read": counters["events_read"], "join_rows": counters["join_rows"]}))


if __name__ == "__main__":
    main()
