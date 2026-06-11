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


def validate_key(key):
   """Cheap auth check against the metadata API. Returns True/False, or None
   when the check itself was impossible (offline) — caller decides."""
   import base64
   import urllib.error
   import urllib.request

   req = urllib.request.Request(
      "https://hist.databento.com/v0/metadata.list_datasets",
      headers={"Authorization": "Basic "
               + base64.b64encode(f"{key}:".encode()).decode()},
   )
   try:
      with urllib.request.urlopen(req, timeout=10):
         return True
   except urllib.error.HTTPError as e:
      return False if e.code in (401, 403) else None
   except OSError:
      return None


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

   for attempt in range(3):
      try:
         key = input("Databento API key (db-...): ").strip()
      except EOFError:
         key = ""
      if not key:
         break
      ok = validate_key(key)
      if ok is False:
         print("that key was rejected by Databento — check for typos and try again",
               file=sys.stderr)
         continue
      if ok is None:
         print("could not reach Databento to verify the key; saving it anyway",
               file=sys.stderr)
      path.parent.mkdir(parents=True, exist_ok=True)
      path.write_text(f"api_key={key}\n", encoding="utf-8")
      print(f"saved to {path}")
      return key

   print("an API key is required — set DATABENTO_API_KEY, or fix the saved key "
         f"in {path}", file=sys.stderr)
   raise SystemExit(1)
