# Spread Wire

Live executed **calendar-spread** alerts reconstructed from the OPRA options
tape, with a Trade Alert-style console feed and a local web dashboard.

Legs of a multi-leg execution print on the same venue with the same nanosecond
timestamp; Spread Wire clusters those prints, classifies the package
(calendar, ratio calendar, diagonal, vertical, ...), infers direction against
each leg's NBBO mid, and alerts.

```
SPREAD ALERT: >> 18 MSTR Jun26 18th/Jun26 26th 118 Put Spread $1.60 (Theo=$1.38) ASK PHLX 09:30:00.767 MSTR=123.29
```

## Requirements

- A [Databento](https://databento.com) account with an **OPRA live
  subscription** (Standard plan or above). The optional underlying-price
  column additionally uses the EQUS.MINI live feed.
- Historical replay of tcbbo CSVs needs no live license.

## Install

With [uv](https://docs.astral.sh/uv/) (installs Python automatically if needed):

```bash
# macOS
curl -LsSf https://astral.sh/uv/install.sh | sh
# Windows (PowerShell)
irm https://astral.sh/uv/install.ps1 | iex

uv tool install git+https://github.com/<you>/spread-wire
```

Or grab `SpreadWire.exe` from the Releases page (Windows, no Python needed —
click "More info → Run anyway" past the SmartScreen warning for unsigned exes).

## Run

```bash
spread-wire
```

The zero-argument default: prompts for your Databento API key on first run
(stored in the per-user config dir), discovers every optionable single-name
underlying (indices and ETFs excluded), streams live calendar-spread alerts,
and opens the dashboard at <http://localhost:8412>.

Useful flags:

| flag | effect |
|---|---|
| `--live MSTR.OPT TSLA.OPT` | watchlist instead of all single names |
| `--live ALL` | the raw full tape, indices and ETFs included |
| `--type CALENDAR` | only this spread type (default in zero-arg mode) |
| `--min-size 5` | hide prints smaller than 5 lots |
| `--min-near-days 60` | only calendars with the near leg ≥ 60 days out |
| `--stocks` | live underlying price column (EQUS.MINI) |
| `--out alerts.txt` | append alerts to a file |
| `--record tape.dbn` | capture the raw feed for free re-analysis |
| `--start 2026-06-10T19:56:00Z --duration 150` | intraday replay (last 24h) |
| `--replay file.csv` | run a historical tcbbo CSV through the engine |
| `--web 9000` / `--no-browser` | dashboard port / don't auto-open it |

## License note

Market data is licensed for your own use. Don't expose the dashboard or
redistribute the alerts publicly — real-time OPRA redistribution requires a
separate (expensive) agreement.
