"""Spread Wire command-line entry point.

Run with no arguments for the default experience: discover the single-name
universe, stream live calendar-spread alerts, and open the dashboard at
http://localhost:8412.
"""

import argparse
import os
import sys
import threading
import webbrowser

from .config import api_key
from .engine import SpreadStream, colorize, replay

DEFAULT_PORT = 8412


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
   ap.add_argument("--web", type=int, metavar="PORT",
                   help=f"serve the live dashboard at http://localhost:PORT")
   ap.add_argument("--no-browser", action="store_true",
                   help="do not auto-open the dashboard in the default browser")
   args = ap.parse_args()

   # zero-arg default: single-name calendars, dashboard, browser
   default_mode = not args.live and not args.replay
   if default_mode:
      args.live = ["STOCKS"]
      args.type = args.type or "CALENDAR"
      args.web = args.web or DEFAULT_PORT

   # resolve the key first: before the server starts or the browser opens,
   # so the first-run prompt is the only thing asking for attention.
   # replay mode reads a local file and needs no key at all.
   key = None if args.replay else api_key()

   out = open(args.out, "a", encoding="utf-8") if args.out else None
   use_color = sys.stdout.isatty() or os.environ.get("CLICOLOR_FORCE") == "1"
   web_push = None
   if args.web:
      from .web import start_web
      web_push = start_web(args.web)
      if not args.no_browser:
         threading.Timer(1.5, webbrowser.open,
                         args=(f"http://localhost:{args.web}",)).start()

   def emit(line, data=None):
      print(colorize(line) if use_color else line, flush=True)
      if out:
         out.write(line + "\n")
         out.flush()
      if web_push and data:
         web_push(data)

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
