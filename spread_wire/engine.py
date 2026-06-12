"""Spread reconstruction engine.

Legs of a multi-leg execution print on the same venue with the same
nanosecond ts_event. SpreadStream clusters prints on (root, publisher,
ts_event) and emits a classified alert once a cluster is FLUSH_NS older
than the newest event seen.
"""

import re
from collections import Counter
from datetime import datetime
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")

FLUSH_NS = 1_000_000_000  # close a cluster 1s (event time) after its last leg
SWEEP_NS = 250_000_000    # scan the buffer for flushable clusters every 250ms
PX_SCALE = 1e-9           # DBN fixed-precision price scale

OSI_SYMBOL = re.compile(r"^(?P<root>\S+)\s*(?P<date>\d{6})(?P<cp>[CP])(?P<strike>\d{8})$")

# OPRA publisher_id -> venue, per Databento metadata.list_publishers
VENUES = {
   "20": "AMEX", "21": "BOX", "22": "CBOE", "23": "EMLD", "24": "EDGX",
   "25": "GEMX", "26": "ISE", "27": "MRX", "28": "MIAX", "29": "ARCA",
   "30": "OPRA", "31": "PEARL", "32": "NSDQ", "33": "NSDQTX", "34": "C2",
   "35": "PHLX", "36": "BZX", "37": "MEMX", "61": "SPHR", "108": "MX2",
   "109": "IEX",
}

# cash-settled index option roots, excluded from the STOCKS universe
INDEX_ROOTS = {
   "SPX", "SPXW", "XSP", "NDX", "NDXP", "RUT", "RUTW", "MRUT",
   "VIX", "VIXW", "DJX", "OEX", "XEO", "NANOS", "XND",
}

# index/sector/levered/single-stock ETF roots (share-settled, so OPRA can't
# distinguish them from stocks). This curated list is the one maintenance
# point of the universe pipeline — edit freely. Databento's security-master
# subscription would automate it if ever needed.
ETF_ROOTS = {
   "SPY", "QQQ", "IWM", "DIA", "MDY", "RSP", "EEM", "EFA", "EWZ", "FXI", "KWEB",
   "GLD", "SLV", "GDX", "GDXJ", "USO", "UNG", "TLT", "TBT", "HYG", "LQD", "JNK",
   "XLF", "XLE", "XLK", "XLV", "XLI", "XLP", "XLU", "XLY", "XLB", "XLRE", "XLC",
   "XBI", "XRT", "SMH", "SOXX", "ARKK", "KRE", "VXX", "UVXY", "UVIX", "SVIX",
   "SQQQ", "TQQQ", "SPXL", "SPXS", "SOXL", "SOXS", "TSLL", "NVDL", "MSTU", "MSTZ",
   "BITO", "IBIT", "FBTC", "ETHA",
   # second tier: sector/country/commodity/bond ETFs with active options
   "XOP", "OIH", "XME", "IBB", "ITB", "XHB", "IYR", "VNQ", "IYT", "JETS", "ITA",
   "EWJ", "EWY", "EWT", "EWW", "EWG", "EWU", "EWA", "EWC", "EWH", "INDA", "VEA", "VWO",
   "IEF", "SHY", "AGG", "BND", "EMB", "KBE", "TMF", "TMV",
   "NUGT", "DUST", "JNUG", "ERX", "BOIL", "KOLD", "UCO", "SCO", "DBA", "DBC",
   "URA", "URNM", "LIT", "TAN", "ICLN", "COPX", "SIL", "SILJ", "PPLT", "AAAU", "SGOL", "BAR",
   "FAS", "FAZ", "LABU", "LABD", "YINN", "YANG", "MSOS", "MJ",
   # crypto & single-stock yield/levered ETFs
   "GBTC", "ETHE", "BITX", "MSTY", "CONY", "NVDY", "TSLY", "ULTY", "MSTX", "SBIT",
   "AMDL", "GGLL", "METU", "BRKU",
}

# Trade Alert-style coloring: green = bought at ask, red = sold at bid,
# yellow = traded at mid. Bright variants by default (dark terminals).
CHIP_COLOR = {
   "ASK": "\033[92m", "BID": "\033[91m", "MID": "\033[93m",
   "BOT": "\033[92m", "SLD": "\033[91m", "?": "\033[93m",
}
BOLD, RESET = "\033[1m", "\033[0m"


def light_palette():
   """Switch to the dark ANSI variants, readable on white backgrounds."""
   CHIP_COLOR.update({
      "ASK": "\033[32m", "BID": "\033[31m", "MID": "\033[33m",
      "BOT": "\033[32m", "SLD": "\033[31m", "?": "\033[33m",
   })


def parse_osi(symbol):
   """OSI option symbol -> {root, exp, cp, strike} or None."""
   m = OSI_SYMBOL.match(symbol)
   if not m:
      return None
   return {
      "root": m["root"],
      "exp": f"20{m['date'][:2]}-{m['date'][2:4]}-{m['date'][4:6]}",
      "cp": m["cp"],
      "strike": int(m["strike"]) / 1000,
   }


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


def ta_exp(exp):
   """2026-06-18 -> 'Jun26 18th'; monthlies (3rd Friday) drop the day: 'Jul26'."""
   d = datetime.strptime(exp, "%Y-%m-%d")
   mon = d.strftime("%b%y")
   if d.weekday() == 4 and 15 <= d.day <= 21:
      return mon
   suffix = "th" if 11 <= d.day <= 13 else {1: "st", 2: "nd", 3: "rd"}.get(d.day % 10, "th")
   return f"{mon} {d.day}{suffix}"


def colorize(line):
   repl = lambda m: CHIP_COLOR[m.group(1)] + m.group(1) + RESET
   if line.startswith("SPREAD ALERT:"):
      line = re.sub(r"(?<=>> )(\d+ )(.+? Spread(?: \(\d+x\d+\))?)",
                    lambda m: m.group(1) + BOLD + m.group(2) + RESET, line, count=1)
      chip = re.search(r"(?<= )(ASK|BID|MID)(?= [A-Z0-9]{2,6} \d{2}:)", line)
      if chip:
         line = line.replace(">>", CHIP_COLOR[chip.group(1)] + ">>" + RESET, 1)
      return re.sub(r"(?<= )(ASK|BID|MID)(?= [A-Z0-9]{2,6} \d{2}:)", repl, line)
   line = re.sub(r"(BOT|SLD|\?)(?=  \[)", repl, line)
   return BOLD + line[:16] + RESET + line[16:]


class SpreadStream:
   """Order-tolerant streaming clusterer. Feed prints via add(); alerts fire
   through on_alert(line, data) once a cluster is FLUSH_NS older than the
   newest event. The flush sweep runs at most every SWEEP_NS of event time
   so per-print cost stays O(1) under full-market bursts."""

   def __init__(self, on_alert, want_type=None, min_size=1, exclude_roots=frozenset(),
                min_near_days=0):
      self.buf = {}        # (root, publisher_id, ts_event) -> [legs]
      self.last_ts = 0
      self.last_sweep = 0
      self.on_alert = on_alert
      self.want_type = want_type
      self.min_size = min_size
      self.exclude_roots = exclude_roots
      self.min_near_days = min_near_days
      self.counts = Counter()
      self.seen = {}       # sig -> ts_event; cross-venue dedupe, pruned on sweep
      self.stock_prices = {}  # symbol -> last trade px, fed by the equities thread

   def add(self, root, pub, ts_event, leg):
      if root in self.exclude_roots:
         return
      self.buf.setdefault((root, pub, ts_event), []).append(leg)
      if ts_event > self.last_ts:
         self.last_ts = ts_event
      if self.last_ts - self.last_sweep >= SWEEP_NS:
         self.last_sweep = self.last_ts
         self._flush(self.last_ts - FLUSH_NS)

   def _flush(self, cutoff):
      for key in [k for k in self.buf if int(k[2]) <= cutoff]:
         self._emit(key, self.buf.pop(key))
      stale = cutoff - 10 * FLUSH_NS
      for sig in [s for s, ts in self.seen.items() if int(ts) <= stale]:
         del self.seen[sig]

   def drain(self):
      for key in list(self.buf):
         self._emit(key, self.buf.pop(key))

   def _emit(self, key, legs):
      root, pub, ts = key
      legs.sort(key=lambda l: (l["exp"], l["strike"]))
      sig = (root, ts, tuple((l["exp"], l["strike"], l["cp"], l["size"], l["price"]) for l in legs))
      if sig in self.seen:
         return
      self.seen[sig] = ts
      label = classify(legs)
      self.counts[label] += 1
      if label == "UNPAIRED-LEG":
         return
      if self.want_type and label != self.want_type:
         return
      if min(l["size"] for l in legs) < self.min_size:
         return
      t = datetime.fromtimestamp(int(ts) / 1e9, tz=ET).strftime("%H:%M:%S.%f")[:-3]
      venue = VENUES.get(str(pub), f"pub{pub}")
      if label in ("CALENDAR", "RATIO-CALENDAR"):
         near, far = legs[0], legs[-1]
         event_date = datetime.fromtimestamp(int(ts) / 1e9, tz=ET).date()
         near_date = datetime.strptime(near["exp"], "%Y-%m-%d").date()
         dte_near = (near_date - event_date).days
         if self.min_near_days and dte_near < self.min_near_days:
            return
         net = far["price"] - near["price"]
         total = far["price"] + near["price"]
         chip = {"BOT": "ASK", "SLD": "BID", "?": "MID"}[direction(legs)]
         cp = "Put" if near["cp"] == "P" else "Call"
         size = min(near["size"], far["size"])
         ratio = f" ({near['size']}x{far['size']})" if label == "RATIO-CALENDAR" else ""
         theo = (round(far["mid"] - near["mid"], 2)
                 if near["mid"] is not None and far["mid"] is not None else None)
         if chip == "MID" or theo is None:
            px = f"${net:.2f}/${total:.2f}"
         else:
            px = f"${net:.2f} (Theo=${theo:.2f})"
         und = self.stock_prices.get(root)
         tail = f" {root}={und:.2f}" if und else ""
         line = (f"SPREAD ALERT: >> {size} {root} {ta_exp(near['exp'])}/{ta_exp(far['exp'])} "
                 f"{near['strike']:g} {cp} Spread{ratio} {px} {chip} {venue} {t}{tail}")
         self.on_alert(line, {
            "kind": label, "root": root, "size": size, "cp": cp,
            "near": ta_exp(near["exp"]), "far": ta_exp(far["exp"]),
            "strike": near["strike"], "net": round(net, 2), "total": round(total, 2),
            "theo": theo, "chip": chip, "venue": venue, "time": t,
            "dte_near": dte_near,
            "und": round(und, 2) if und else None,
            "ratio": [near["size"], far["size"]] if label == "RATIO-CALENDAR" else None,
         })
         return
      desc = " / ".join(fmt_leg(l) for l in legs)
      extra = ""
      if label == "DIAGONAL":
         near, far = legs[0], legs[-1]
         extra = f"  net {far['price'] - near['price']:+.2f}"
         if near["mid"] is not None and far["mid"] is not None:
            extra += f" theo {far['mid'] - near['mid']:+.2f}"
         extra += f" {direction(legs)}"
      self.on_alert(f"{label:<16} {root:<6} {desc}{extra}  [{venue} {t} ET]", None)


def replay(path, stream):
   """Run a historical tcbbo CSV through the engine in event order."""
   import csv

   with open(path, newline="", encoding="utf-8") as f:
      rows = list(csv.DictReader(f))
   rows.sort(key=lambda r: int(r["ts_event"]))
   for row in rows:
      occ = parse_osi(row["symbol"])
      if occ is None:
         continue
      try:
         bid, ask = float(row["bid_px_00"]), float(row["ask_px_00"])
         mid = (bid + ask) / 2 if 0 < bid <= ask else None
      except ValueError:
         mid = None
      stream.add(occ["root"], row["publisher_id"], int(row["ts_event"]),
                 {**occ, "price": float(row["price"]), "size": int(row["size"]), "mid": mid})
   stream.drain()
