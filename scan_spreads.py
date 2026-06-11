#!/usr/bin/env python3
"""Detect executed option spreads (calendars first) from a Massive.com
us_options_opra/trades_v1 daily flat file.

Usage:
   python3 scan_spreads.py path/to/2026-06-09.csv.gz [--underlying SPY] [--type CALENDAR]
   python3 scan_spreads.py --selftest

Legs of a multi-leg execution print as separate trade records that share the
same exchange id and the same nanosecond participant_timestamp, flagged with
OPRA multi-leg condition codes. OPRA assigns no spread/order id, so grouping
on (occ root, exchange, participant_timestamp) is the standard reconstruction.
"""

import argparse
import csv
import gzip
import io
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone, timedelta

# OPRA sale conditions that mark a leg of a multi-leg execution
# (per GET /v3/reference/conditions?asset_class=options)
MULTI_LEG_CONDITIONS = {
   232,  # Multi Leg auto-electronic trade
   233,  # Multi Leg Auction
   234,  # Multi Leg Cross
   235,  # Multi Leg floor trade
   236,  # Multi Leg auto-electronic trade against single leg(s)
   238,  # Multi Leg Auction against single leg(s)
   239,  # Multi Leg floor trade against single leg(s)
   246,  # Multi Leg Floor Trade of Proprietary Products
}

OCC_TICKER = re.compile(r"^O:(?P<root>.+?)(?P<date>\d{6})(?P<cp>[CP])(?P<strike>\d{8})$")

ET = timezone(timedelta(hours=-4))  # EDT; good enough for display


def parse_occ(ticker):
   m = OCC_TICKER.match(ticker)
   if not m:
      return None
   return {
      "root": m["root"],
      "exp": f"20{m['date'][:2]}-{m['date'][2:4]}-{m['date'][4:6]}",
      "cp": m["cp"],
      "strike": int(m["strike"]) / 1000,
   }


def parse_conditions(raw):
   if not raw:
      return []
   return [int(tok) for tok in re.split(r"[^\d]+", raw) if tok]


def classify(legs):
   """legs: list of dicts with cp, strike, exp, size. Returns a spread label."""
   if len(legs) == 1:
      return "UNPAIRED-LEG"
   if len(legs) > 2:
      return f"COMPLEX-{len(legs)}-LEG"
   a, b = legs
   same_type = a["cp"] == b["cp"]
   same_strike = a["strike"] == b["strike"]
   same_exp = a["exp"] == b["exp"]
   if same_type and same_strike and not same_exp:
      return "CALENDAR" if a["size"] == b["size"] else "RATIO-CALENDAR"
   if same_type and not same_strike and not same_exp:
      return "DIAGONAL"
   if same_type and not same_strike and same_exp:
      return "VERTICAL"
   if not same_type and same_exp:
      return "STRADDLE" if same_strike else "STRANGLE/RISK-REV"
   return "OTHER-2-LEG"


def scan(stream, want_underlying=None):
   groups = defaultdict(list)
   total = kept = 0
   reader = csv.DictReader(stream)
   for row in reader:
      total += 1
      if not (set(parse_conditions(row["conditions"])) & MULTI_LEG_CONDITIONS):
         continue
      occ = parse_occ(row["ticker"])
      if occ is None:
         continue
      if want_underlying and occ["root"] != want_underlying:
         continue
      kept += 1
      key = (occ["root"], row["exchange"], row["participant_timestamp"])
      groups[key].append({
         **occ,
         "price": float(row["price"]),
         "size": int(float(row["size"])),
      })
   return groups, total, kept


def fmt_leg(leg):
   return f"{leg['exp']} {leg['strike']:g}{leg['cp']} x{leg['size']} @{leg['price']:.2f}"


def report(groups, want_type=None, limit=40):
   counts = Counter()
   lines = []
   for (root, exchange, ts), legs in sorted(groups.items(), key=lambda kv: kv[0][2]):
      legs.sort(key=lambda l: (l["exp"], l["strike"]))
      label = classify(legs)
      counts[label] += 1
      if want_type and label != want_type:
         continue
      t = datetime.fromtimestamp(int(ts) / 1e9, tz=ET).strftime("%H:%M:%S")
      desc = " / ".join(fmt_leg(l) for l in legs)
      extra = ""
      if label in ("CALENDAR", "RATIO-CALENDAR"):
         near, far = legs[0], legs[-1]
         extra = f"  net(far-near) {far['price'] - near['price']:+.2f}"
      lines.append(f"{label:<16} {root:<6} {desc}{extra}  [exch {exchange} {t} ET]")
   return counts, lines[:limit], max(0, len(lines) - limit)


SELFTEST_CSV = """ticker,conditions,correction,exchange,participant_timestamp,price,sip_timestamp,size
O:SPY260611C00735000,232,0,303,1749470400000000111,5.59,1749470400000000200,50
O:SPY260612C00735000,232,0,303,1749470400000000111,6.75,1749470400000000200,50
O:NVDA260619C00150000,229,0,312,1749470401000000000,4.10,1749470401000000100,10
O:TSLA260619P00200000,234,0,309,1749470402000000222,7.80,1749470402000000300,25
O:TSLA260717P00190000,234,0,309,1749470402000000222,9.95,1749470402000000300,25
O:AAPL260619C00210000,232,0,303,1749470403000000333,3.10,1749470403000000400,30
O:AAPL260619C00220000,232,0,303,1749470403000000333,1.45,1749470403000000400,30
O:QQQ260612P00530000,236,0,302,1749470404000000444,2.20,1749470404000000500,40
O:MSTR260619C01500000,235,0,307,1749470405000000555,55.00,1749470405000000600,5
O:MSTR260918C01500000,235,0,307,1749470405000000555,98.50,1749470405000000600,10
"""


def main():
   ap = argparse.ArgumentParser()
   ap.add_argument("file", nargs="?", help="trades_v1 daily csv.gz")
   ap.add_argument("--underlying", help="filter by OCC root, e.g. SPY")
   ap.add_argument("--type", help="only print this spread type, e.g. CALENDAR")
   ap.add_argument("--selftest", action="store_true", help="run on built-in synthetic tape")
   args = ap.parse_args()

   if args.selftest:
      stream = io.StringIO(SELFTEST_CSV)
   elif args.file:
      stream = io.TextIOWrapper(gzip.open(args.file, "rb"), encoding="utf-8")
   else:
      ap.error("provide a flat file or --selftest")

   groups, total, kept = scan(stream, args.underlying)
   counts, lines, hidden = report(groups, args.type)

   print(f"trades scanned: {total:,} | multi-leg prints kept: {kept:,} | executions reconstructed: {sum(counts.values()):,}\n")
   for label, n in counts.most_common():
      print(f"  {label:<16} {n:,}")
   print()
   for line in lines:
      print(line)
   if hidden:
      print(f"... {hidden} more (raise limit in report())")


if __name__ == "__main__":
   main()
