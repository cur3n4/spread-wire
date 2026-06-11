"""API-key resolution: env var, then config file, then interactive prompt."""

import os
import sys
from pathlib import Path

APP = "spread-wire"


def config_dir():
   if sys.platform == "win32":
      base = Path(os.environ.get("APPDATA", Path.home()))
   elif sys.platform == "darwin":
      base = Path.home() / "Library" / "Application Support"
   else:
      base = Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config"))
   return base / APP


def api_key():
   key = os.environ.get("DATABENTO_API_KEY")
   if key:
      return key
   path = config_dir() / "config"
   if path.exists():
      for line in path.read_text(encoding="utf-8").splitlines():
         if line.startswith("api_key="):
            key = line.split("=", 1)[1].strip()
            if key:
               return key
   try:
      key = input("Databento API key (db-...): ").strip()
   except EOFError:
      key = ""
   if not key:
      print("an API key is required — set DATABENTO_API_KEY or run interactively",
            file=sys.stderr)
      raise SystemExit(1)
   path.parent.mkdir(parents=True, exist_ok=True)
   path.write_text(f"api_key={key}\n", encoding="utf-8")
   print(f"saved to {path}")
   return key
