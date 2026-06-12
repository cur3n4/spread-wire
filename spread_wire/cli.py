"""Spread Wire command-line entry point.

Run with no arguments for the default experience: discover the single-name
universe and stream live calendar-spread alerts to the console.
"""

import argparse
import os
import sys

from .config import api_key
from .engine import SpreadStream, colorize, light_palette, replay


def main():
   if os.name == "nt":
      # Constant empty string, never user input: spawning one no-op shell is the
      # documented trick that switches the Windows console into ANSI/VT mode.
      os.system("")

   ap = argparse.ArgumentParser(
      prog="spread-wire",
      description="Live executed calendar-spread alerts from the OPRA options tape "
                  "(requires a Databento OPRA live subscription).",
   )
   ap.add_argument("--live", nargs="+", metavar="PARENT",
                   help="parent symbols (MSTR.OPT ...), ALL for the raw full tape, or "
                        "STOCKS to auto-discover all single-name underlyings at startup "
                        "(default when no mode is given)")
   ap.add_argument("--replay", help="historical tcbbo csv to replay through the engine")
   ap.add_argument("--type", help="only alert on this spread type, e.g. CALENDAR")
   ap.add_argument("--min-size", type=int, default=1, help="suppress alerts below this size")
   ap.add_argument("--min-near-days", type=int, default=0,
                   help="only calendars whose near leg expires at least N days out (60 = ~2 months)")
   ap.add_argument("--out", help="append alerts to this file (as well as stdout)")
   ap.add_argument("--record", help="capture the raw DBN live tape to this file (live mode)")
   ap.add_argument("--start", help="intraday replay from this UTC time, e.g. 2026-06-10T19:15:00Z")
   ap.add_argument("--duration", type=int,
                   help="stop after this many seconds (required for replay into a closed market)")
   ap.add_argument("--stocks", action="store_true",
                   help="stream EQUS.MINI last-trade prices for the underlying column")
   ap.add_argument("--dark", action="store_true",
                   help="dark mode: keep the terminal's own background and use the "
                        "bright alert palette (default is a white console)")
   args = ap.parse_args()

   if not args.dark:
      if os.name == "nt":
         # constant string, never user input: cmd's `color` builtin paints the
         # whole console window white-background/black-text
         os.system("color f0")
      light_palette()

   # zero-arg default: live single-name calendars
   if not args.live and not args.replay:
      args.live = ["STOCKS"]
      args.type = args.type or "CALENDAR"

   # resolve the key first, before the feeds start, so the first-run prompt
   # is the only thing asking for attention.
   # replay mode reads a local file and needs no key at all.
   key = None if args.replay else api_key()

   out = open(args.out, "a", encoding="utf-8") if args.out else None
   use_color = sys.stdout.isatty() or os.environ.get("CLICOLOR_FORCE") == "1"

   def emit(line, data=None):
      print(colorize(line) if use_color else line, flush=True)
      if out:
         out.write(line + "\n")
         out.flush()

   stream = SpreadStream(on_alert=emit, want_type=args.type, min_size=args.min_size,
                         min_near_days=args.min_near_days)

   if args.replay:
      replay(args.replay, stream)
      print("\nreplay totals:")
      for label, n in stream.counts.most_common():
         print(f"  {label:<16} {n:,}")
      return

   from .feeds import discover_universe, live

   parents = args.live
   if parents == ["STOCKS"]:
      print("discovering optionable single-name universe...", flush=True)
      parents = discover_universe(key)

   try:
      live(key, parents, stream, record=args.record, start=args.start,
           duration=args.duration, stocks=args.stocks)
   except KeyboardInterrupt:
      pass
   except Exception as e:
      if "Failed to resolve symbol" not in str(e):
         raise
      n = str(e).count("Failed to resolve symbol")
      print(f"[note] {n} subscribed roots had no resolvable options "
            f"(delisted/special roots); data was unaffected", file=sys.stderr)
   finally:
      stream.drain()
      if out:
         out.close()


if __name__ == "__main__":
   main()
