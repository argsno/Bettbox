#!/usr/bin/env python3
"""Summarize Smart diagnostic JSONL logs.

Usage:
  python3 scripts/smart_diag_report.py <file-or-dir> [--sites N]

The app writes logs to <homeDir>/smart-log/smart-YYYY-MM-DD.jsonl. All
statistics are computed locally; malformed lines are skipped.
"""

import argparse
import datetime as dt
import json
import math
import os
import sys
from collections import Counter, defaultdict


def load_events(path):
    files = []
    if os.path.isdir(path):
        for name in sorted(os.listdir(path)):
            if name.startswith("smart-") and name.endswith(".jsonl"):
                files.append(os.path.join(path, name))
    else:
        files = [path]
    events = []
    skipped = 0
    for file in files:
        with open(file, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    skipped += 1
                    continue
                if isinstance(ev, dict):
                    events.append(ev)
                else:
                    skipped += 1
    events.sort(key=lambda e: e.get("ts") or 0)
    return files, events, skipped


def pct(values, p):
    if not values:
        return None
    data = sorted(values)
    if len(data) == 1:
        return data[0]
    rank = (len(data) - 1) * p
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return data[int(rank)]
    return data[lo] + (data[hi] - data[lo]) * (rank - lo)


def fmt(value, digits=1):
    if value is None:
        return "-"
    return f"{value:.{digits}f}"


def fmt_pcts(values, digits=0):
    if not values:
        return "n=0"
    return "p50={} p90={} p99={} n={}".format(
        fmt(pct(values, 0.5), digits),
        fmt(pct(values, 0.9), digits),
        fmt(pct(values, 0.99), digits),
        len(values),
    )


def fmt_ts(ms):
    if not ms:
        return "-"
    return dt.datetime.fromtimestamp(ms / 1000).strftime("%Y-%m-%d %H:%M")


def print_conn_report(conns, title="conn", sites_limit=10):
    if not conns:
        print(f"\n== {title}: no events ==")
        return
    outcomes = Counter(e.get("out") or "unknown" for e in conns)
    total = len(conns)
    ok = [e for e in conns if e.get("out") == "ok"]
    print(f"\n== {title}: {total} connections ==")
    for key in ("ok", "fail", "silent", "unanswered", "read_error", "cancel"):
        if outcomes.get(key):
            print(f"  {key:11s} {outcomes[key]:5d}  {outcomes[key] / total * 100:5.1f}%")
    other = total - sum(outcomes.get(k, 0) for k in ("ok", "fail", "silent", "unanswered", "read_error", "cancel"))
    if other:
        print(f"  other       {other:5d}  {other / total * 100:5.1f}%")

    waits = [e["wait_ms"] for e in ok if isinstance(e.get("wait_ms"), (int, float))]
    ttfbs = [e["ttfb_ms"] for e in ok if isinstance(e.get("ttfb_ms"), (int, float))]
    fail_waits = [
        e["wait_ms"]
        for e in conns
        if e.get("out") in ("fail", "silent", "unanswered", "read_error")
        and isinstance(e.get("wait_ms"), (int, float))
    ]
    print(f"  ok wait_ms   {fmt_pcts(waits)}")
    print(f"  ok ttfb_ms   {fmt_pcts(ttfbs)}")
    print(f"  fail wait_ms {fmt_pcts(fail_waits)}")

    errors = Counter(e.get("err") for e in conns if e.get("err"))
    if errors:
        print("  errors:", ", ".join(f"{k}={v}" for k, v in errors.most_common()))

    hedged = [e for e in conns if e.get("hedged")]
    if hedged:
        backup_won = [e for e in hedged if e.get("win") and e.get("win") != e.get("pick")]
        print(
            f"  hedge: started={len(hedged)} ({len(hedged) / total * 100:.1f}%), "
            f"backup_won={len(backup_won)} ({len(backup_won) / max(len(hedged), 1) * 100:.0f}% of hedges)"
        )

    hits = sum(1 for e in conns if e.get("site_hit"))
    misses = sum(1 for e in conns if e.get("site_miss"))
    known = sum(1 for e in conns if e.get("site_known"))
    explores = sum(1 for e in conns if e.get("explore"))
    pinned = sum(1 for e in conns if e.get("pinned"))
    print(
        f"  site: hit={hits} miss={misses} known={known} "
        f"pending={sum(1 for e in conns if e.get('site_pending'))} "
        f"explore={explores} pinned={pinned}"
    )

    switches = 0
    same_site_pairs = 0
    last_win = {}
    for e in sorted(conns, key=lambda x: x.get("ts") or 0):
        win = e.get("win")
        site = e.get("site")
        if not win or not site or e.get("out") != "ok":
            continue
        if site in last_win:
            same_site_pairs += 1
            if last_win[site] != win:
                switches += 1
        last_win[site] = win
    if same_site_pairs:
        print(f"  exit switches: {switches}/{same_site_pairs} successive ok conns ({switches / same_site_pairs * 100:.1f}%)")

    by_site = defaultdict(list)
    for e in conns:
        if e.get("site"):
            by_site[e["site"]].append(e)
    rows = sorted(by_site.items(), key=lambda kv: len(kv[1]), reverse=True)[:sites_limit]
    if rows:
        print(f"  top sites (by connections):")
        print("    site                          n   ok%   wait p50/p90   ttfb p50/p90   members")
        for site, items in rows:
            sit_ok = [e for e in items if e.get("out") == "ok"]
            sit_ttfb = [e["ttfb_ms"] for e in sit_ok if isinstance(e.get("ttfb_ms"), (int, float))]
            sit_wait = [e["wait_ms"] for e in sit_ok if isinstance(e.get("wait_ms"), (int, float))]
            members = sorted({e.get("win") for e in sit_ok if e.get("win")})
            print(
                f"    {site[:28]:28s} {len(items):5d} {len(sit_ok) / len(items) * 100:5.0f}"
                f"   {fmt(pct(sit_wait, 0.5)):>7s}/{fmt(pct(sit_wait, 0.9)):>7s}"
                f"   {fmt(pct(sit_ttfb, 0.5)):>7s}/{fmt(pct(sit_ttfb, 0.9)):>7s}"
                f"   {len(members)}"
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", help="JSONL file or directory of smart-*.jsonl")
    parser.add_argument("--sites", type=int, default=10, help="top sites to print")
    args = parser.parse_args()

    files, events, skipped = load_events(args.path)
    if not events:
        print("No events found (files: {})".format(", ".join(files) or "-"), file=sys.stderr)
        return 1

    kinds = Counter(e.get("e") or "?" for e in events)
    print("files:", len(files), "events:", len(events), "skipped:", skipped)
    print("range:", fmt_ts(events[0].get("ts")), "->", fmt_ts(events[-1].get("ts")))
    print("kinds:", ", ".join(f"{k}={v}" for k, v in sorted(kinds.items())))
    profiles = {e.get("profile") for e in events if e.get("profile")}
    versions = {e.get("v") for e in events if e.get("v")}
    nets = {e.get("net") for e in events if e.get("net")}
    if profiles or versions or nets:
        print("meta: profiles={} versions={} nets={}".format(len(profiles), sorted(versions), len(nets)))

    conns = [e for e in events if e.get("e") == "conn"]
    groups = defaultdict(list)
    for e in conns:
        groups[e.get("g") or "(none)"].append(e)
    if len(groups) <= 1:
        print_conn_report(conns, "conn", args.sites)
    else:
        print_conn_report(conns, "conn (all groups)", args.sites)
        for group, items in sorted(groups.items(), key=lambda kv: len(kv[1]), reverse=True):
            print_conn_report(items, f"conn [{group}]", min(args.sites, 5))

    xfers = [e for e in events if e.get("e") == "xfer"]
    if xfers:
        xs = [e["xfer_ms"] for e in xfers if isinstance(e.get("xfer_ms"), (int, float))]
        slow = sum(1 for e in xfers if e.get("slow"))
        demoted = sum(1 for e in xfers if e.get("demoted"))
        print(f"\n== xfer: {len(xfers)} samples, slow={slow}, demoted={demoted} ==")
        print(f"  xfer_ms {fmt_pcts(xs)}")

    reverted = [e for e in events if e.get("e") == "revert"]
    if reverted:
        print(f"\n== revert: {len(reverted)} silent timeouts later answered ==")

    tcp = [e for e in events if e.get("e") == "tcp"]
    if tcp:
        loss = [e for e in tcp if e.get("loss")]
        ratios = [e["ratio"] for e in loss if isinstance(e.get("ratio"), (int, float))]
        print(f"\n== tcp: {len(tcp)} samples, with_loss={len(loss)} ==")
        if ratios:
            print(f"  retransmit ratio {fmt_pcts([r * 100 for r in ratios], 2)} %")

    probes = [e for e in events if e.get("e") == "probe"]
    if probes:
        urls = [e for e in probes if e.get("kind") == "urltest"]
        svcs = [e for e in probes if e.get("kind") == "service"]
        print(f"\n== probes: urltest={len(urls)} service={len(svcs)} ==")
        for label, items in (("urltest", urls), ("service", svcs)):
            if not items:
                continue
            ok_items = [e for e in items if e.get("out") == "ok"]
            print(f"  {label:8s} ok={len(ok_items)} fail={len(items) - len(ok_items)}")
            if label == "urltest":
                delays = [e["delay_ms"] for e in ok_items if isinstance(e.get("delay_ms"), (int, float))]
                print(f"    delay_ms {fmt_pcts(delays)}")
            else:
                print(
                    "    known={} blocked={} regions={}".format(
                        sum(1 for e in ok_items if e.get("known")),
                        sum(1 for e in ok_items if e.get("blocked")),
                        len({e.get("region") for e in ok_items if e.get("region")}),
                    )
                )

    users = Counter((e.get("action") or "?") for e in events if e.get("e") == "user")
    states = Counter((e.get("action") or "?") for e in events if e.get("e") == "state")
    if users or states:
        print("\n== actions ==")
        if users:
            print("  user:", ", ".join(f"{k}={v}" for k, v in sorted(users.items())))
        if states:
            print("  state:", ", ".join(f"{k}={v}" for k, v in sorted(states.items())))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
