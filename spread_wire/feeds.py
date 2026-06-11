"""Databento live-feed plumbing: universe discovery, OPRA tcbbo consumption,
and the EQUS.MINI last-trade thread for the underlying price column."""

import sys
import threading
import time
from datetime import datetime, timedelta, timezone

from .engine import ETF_ROOTS, INDEX_ROOTS, PX_SCALE, parse_osi

SUBSCRIBE_CHUNK = 100  # parent symbols per subscribe request
DISCOVERY_IDLE_S = 5   # no new root this long while records flow = flood over
DISCOVERY_MAX_S = 90   # hard stop for the discovery session


def discover_universe(key):
   """Throwaway ALL_SYMBOLS session: harvest the symbol-mapping flood (every
   root with listed options), drop index/ETF roots, return parent symbols."""
   import databento as db

   client = db.Live(key=key)
   # a short replay start guarantees the gateway sends mappings even off-hours
   start = (datetime.now(timezone.utc) - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
   client.subscribe(dataset="OPRA.PILLAR", schema="tcbbo", symbols="ALL_SYMBOLS", start=start)
   threading.Timer(DISCOVERY_MAX_S, client.stop).start()
   roots = set()
   last_new = time.monotonic()
   for rec in client:
      if isinstance(rec, db.SymbolMappingMsg):
         root = rec.stype_out_symbol[:6].strip()
         if root not in roots:
            roots.add(root)
            last_new = time.monotonic()
      elif roots and time.monotonic() - last_new > DISCOVERY_IDLE_S:
         break
   client.stop()
   keep = sorted(roots - INDEX_ROOTS - ETF_ROOTS)
   print(f"universe: {len(roots)} optionable roots, {len(roots) - len(keep)} index/ETF "
         f"excluded, subscribing to {len(keep)} single names", flush=True)
   return [r + ".OPT" for r in keep]


def chunked_subscribe(client, symbols, **sub):
   if symbols == "ALL_SYMBOLS":
      client.subscribe(symbols=symbols, **sub)
      return
   for i in range(0, len(symbols), SUBSCRIBE_CHUNK):
      client.subscribe(symbols=symbols[i:i + SUBSCRIBE_CHUNK], **sub)


def stock_feed(key, parents, prices, start=None):
   """Background thread: EQUS.MINI last-trade prices for the underlying column."""
   import databento as db

   client = db.Live(key=key)
   sub = {"dataset": "EQUS.MINI", "schema": "trades"}
   if start:
      sub["start"] = start
   if parents == ["ALL"]:
      client.subscribe(symbols="ALL_SYMBOLS", **sub)
   else:
      chunked_subscribe(client, [p.split(".")[0] for p in parents], **sub)
   names = {}
   for rec in client:
      if isinstance(rec, db.SymbolMappingMsg):
         names[rec.instrument_id] = rec.stype_out_symbol
      elif hasattr(rec, "price"):
         sym = names.get(rec.instrument_id)
         if sym:
            prices[sym] = rec.price * PX_SCALE


def live(key, parents, stream, record=None, start=None, duration=None, stocks=False):
   """Consume the OPRA tcbbo feed into a SpreadStream until stopped."""
   import databento as db

   raw = {}     # instrument_id -> OSI string (full market maps ~1.5M of these)
   parsed = {}  # instrument_id -> parsed OCC, filled lazily on first print

   client = db.Live(key=key)
   if duration:
      # client.stop() also flushes the client's internal buffer; without it a
      # replay into a closed market strands the final records there forever
      threading.Timer(duration, client.stop).start()
   if stocks:
      threading.Thread(target=stock_feed, args=(key, parents, stream.stock_prices, start),
                       daemon=True).start()
   if record:
      client.add_stream(open(record, "wb"))
      print(f"recording raw DBN tape to {record}", flush=True)
   sub = {"dataset": "OPRA.PILLAR", "schema": "tcbbo"}
   if start:
      sub["start"] = start  # intraday replay from this UTC time
   if parents == ["ALL"]:
      client.subscribe(symbols="ALL_SYMBOLS", **sub)
      print("subscribed: ALL_SYMBOLS (full OPRA tape) — waiting for prints...", flush=True)
   else:
      chunked_subscribe(client, parents, stype_in="parent", **sub)
      shown = ", ".join(parents[:5]) + (f", ... ({len(parents)} total)" if len(parents) > 5 else "")
      print(f"subscribed: {shown} — waiting for prints...", flush=True)
   n = 0
   for rec in client:
      if isinstance(rec, db.SymbolMappingMsg):
         raw[rec.instrument_id] = rec.stype_out_symbol
         continue
      if not hasattr(rec, "price"):
         continue
      occ = parsed.get(rec.instrument_id)
      if occ is None:
         osi = raw.get(rec.instrument_id)
         if osi is None:
            continue
         occ = parse_osi(osi)
         if occ is None:
            continue
         parsed[rec.instrument_id] = occ
      bid = rec.levels[0].bid_px * PX_SCALE
      ask = rec.levels[0].ask_px * PX_SCALE
      mid = (bid + ask) / 2 if 0 < bid <= ask else None
      stream.add(occ["root"], rec.publisher_id, rec.ts_event,
                 {**occ, "price": rec.price * PX_SCALE, "size": rec.size, "mid": mid})
      n += 1
      if n % 500_000 == 0:
         print(f"[stats] {n:,} prints, {sum(stream.counts.values()):,} clusters, "
               f"buffer {len(stream.buf):,}", file=sys.stderr, flush=True)
