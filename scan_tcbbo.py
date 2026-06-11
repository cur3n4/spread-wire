#!/usr/bin/env python3
"""Detect executed option spreads from a Databento OPRA tcbbo CSV
(trades with consolidated BBO attached).

Databento's normalization drops OPRA sale conditions, so multi-leg
executions are reconstructed by timestamp clustering instead: legs of a
package print on the same venue (publisher_id) with the same nanosecond
matching-engine timestamp (ts_event).

Usage:
   python3 scan_tcbbo.py mstr-tcbbo-2026-06-09.csv [--type CALENDAR] [--min-size 1]
"""

import argparse
import bisect
import csv
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone, timedelta

from scan_spreads import classify

OSI_SYMBOL = re.compile(r"^(?P<root>\S+)\s*(?P<date>\d{6})(?P<cp>[CP])(?P<strike>\d{8})$")

ET = timezone(timedelta(hours=-4))

# OPRA publisher_id -> venue, per GET /v0/metadata.list_publishers
VENUES = {
   "20": "AMEX", "21": "BOX", "22": "CBOE", "23": "EMLD", "24": "EDGX",
   "25": "GEMX", "26": "ISE", "27": "MRX", "28": "MIAX", "29": "ARCA",
   "30": "OPRA", "31": "PEARL", "32": "NSDQ", "33": "NSDQTX", "34": "C2",
   "35": "PHLX", "36": "BZX", "37": "MEMX", "61": "SPHR", "108": "MX2",
   "109": "IEX",
}


def load_stock_tape(path):
   """EQUS.MINI trades csv -> (sorted ts list, price list) for as-of lookup."""
   ts_list, px_list = [], []
   with open(path, newline="", encoding="utf-8") as f:
      rows = sorted((int(r["ts_event"]), float(r["price"])) for r in csv.DictReader(f))
   for ts, px in rows:
      ts_list.append(ts)
      px_list.append(px)
   return ts_list, px_list


def stock_price_at(tape, ts):
   ts_list, px_list = tape
   i = bisect.bisect_right(ts_list, ts) - 1
   return px_list[i] if i >= 0 else None


def parse_osi(symbol):
   m = OSI_SYMBOL.match(symbol)
   if not m:
      return None
   return {
      "root": m["root"],
      "exp": f"20{m['date'][:2]}-{m['date'][2:4]}-{m['date'][4:6]}",
      "cp": m["cp"],
      "strike": int(m["strike"]) / 1000,
   }


def scan(stream):
   groups = defaultdict(list)
   total = 0
   for row in csv.DictReader(stream):
      total += 1
      occ = parse_osi(row["symbol"])
      if occ is None:
         continue
      try:
         bid, ask = float(row["bid_px_00"]), float(row["ask_px_00"])
         mid = (bid + ask) / 2 if 0 < bid <= ask else None
      except ValueError:
         mid = None
      key = (occ["root"], row["publisher_id"], row["ts_event"])
      groups[key].append({
         **occ,
         "price": float(row["price"]),
         "size": int(row["size"]),
         "mid": mid,
      })
   return groups, total


def direction(legs):
   """Long calendar = bought far leg, sold near leg (vs each leg's mid)."""
   near, far = legs[0], legs[-1]
   if near["mid"] is None or far["mid"] is None:
      return "?"
   bought_far = far["price"] >= far["mid"]
   sold_near = near["price"] <= near["mid"]
   if bought_far and sold_near:
      return "BOT"
   if not bought_far and not sold_near:
      return "SLD"
   return "?"


def fmt_leg(leg):
   return f"{leg['exp']} {leg['strike']:g}{leg['cp']} x{leg['size']} @{leg['price']:.2f}"


def main():
   ap = argparse.ArgumentParser()
   ap.add_argument("file")
   ap.add_argument("--type", help="only print this spread type, e.g. CALENDAR")
   ap.add_argument("--min-size", type=int, default=1)
   ap.add_argument("--limit", type=int, default=40)
   ap.add_argument("--stock-tape", help="EQUS.MINI trades csv for underlying price column")
   ap.add_argument("--no-dedupe", action="store_true",
                   help="keep same-ns same-legs clusters reported by multiple venues")
   args = ap.parse_args()

   with open(args.file, newline="", encoding="utf-8") as f:
      groups, total = scan(f)
   tape = load_stock_tape(args.stock_tape) if args.stock_tape else None

   counts = Counter()
   lines = []
   seen = set()
   dupes = 0
   for (root, pub, ts), legs in sorted(groups.items(), key=lambda kv: kv[0][2]):
      legs.sort(key=lambda l: (l["exp"], l["strike"]))
      sig = (root, ts, tuple((l["exp"], l["strike"], l["cp"], l["size"], l["price"]) for l in legs))
      if not args.no_dedupe and sig in seen:
         dupes += 1
         continue
      seen.add(sig)
      label = classify(legs)
      counts[label] += 1
      if label == "UNPAIRED-LEG":
         continue
      if args.type and label != args.type:
         continue
      if min(l["size"] for l in legs) < args.min_size:
         continue
      t = datetime.fromtimestamp(int(ts) / 1e9, tz=ET).strftime("%H:%M:%S.%f")[:-3]
      desc = " / ".join(fmt_leg(l) for l in legs)
      extra = ""
      if label in ("CALENDAR", "RATIO-CALENDAR", "DIAGONAL"):
         near, far = legs[0], legs[-1]
         net = far["price"] - near["price"]
         extra = f"  net {net:+.2f}"
         if near["mid"] is not None and far["mid"] is not None:
            extra += f" theo {far['mid'] - near['mid']:+.2f}"
         extra += f" {direction(legs)}"
      root = legs[0]["root"]
      und = ""
      if tape:
         px = stock_price_at(tape, int(ts))
         if px is not None:
            und = f" {root}={px:.2f}"
      venue = VENUES.get(pub, f"pub{pub}")
      lines.append(f"{label:<16} {root:<6} {desc}{extra}  [{venue} {t} ET]{und}")

   single = counts.pop("UNPAIRED-LEG", 0)
   print(f"trades: {total:,} | same-ns clusters (2+ legs): {sum(counts.values()):,} "
         f"| solo prints: {single:,} | cross-venue dupes removed: {dupes:,}\n")
   for label, n in counts.most_common():
      print(f"  {label:<16} {n:,}")
   print()
   for line in lines[:args.limit]:
      print(line)
   if len(lines) > args.limit:
      print(f"... {len(lines) - args.limit} more (use --limit)")


if __name__ == "__main__":
   main()
