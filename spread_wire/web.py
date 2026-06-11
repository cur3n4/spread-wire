"""Embedded dashboard server (--web).

Stdlib only: a ThreadingHTTPServer on a daemon thread serving the
single-page dashboard (index.html) plus a Server-Sent Events endpoint.
New SSE clients receive the session's alert history, then the live tail.
"""

import json
import queue
import sys
import threading
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HEARTBEAT_S = 15
HISTORY_MAX = 2000

_clients = []
_clients_lock = threading.Lock()
_history = deque(maxlen=HISTORY_MAX)


def _index_bytes():
   meipass = getattr(sys, "_MEIPASS", None)  # PyInstaller one-file extraction dir
   base = Path(meipass) / "spread_wire" if meipass else Path(__file__).parent
   return (base / "index.html").read_bytes()


def push(alert):
   """Queue one structured alert for the history buffer and all live clients."""
   _history.append(alert)
   with _clients_lock:
      for q in _clients:
         q.put(alert)


class _Handler(BaseHTTPRequestHandler):

   def log_message(self, *args):
      pass  # keep the alert console clean

   def do_GET(self):
      if self.path in ("/", "/index.html"):
         body = _index_bytes()
         self.send_response(200)
         self.send_header("Content-Type", "text/html; charset=utf-8")
         self.send_header("Content-Length", str(len(body)))
         self.end_headers()
         self.wfile.write(body)
         return
      if self.path == "/events":
         self._serve_events()
         return
      self.send_response(404)
      self.end_headers()

   def _serve_events(self):
      self.send_response(200)
      self.send_header("Content-Type", "text/event-stream")
      self.send_header("Cache-Control", "no-cache")
      self.end_headers()
      q = queue.Queue()
      backlog = list(_history)
      with _clients_lock:
         _clients.append(q)
      try:
         for alert in backlog:
            self._send(alert)
         while True:
            try:
               self._send(q.get(timeout=HEARTBEAT_S))
            except queue.Empty:
               self.wfile.write(b": ping\n\n")
               self.wfile.flush()
      except (BrokenPipeError, ConnectionResetError, OSError):
         pass
      finally:
         with _clients_lock:
            if q in _clients:
               _clients.remove(q)

   def _send(self, alert):
      self.wfile.write(b"data: " + json.dumps(alert).encode() + b"\n\n")
      self.wfile.flush()


def start_web(port):
   """Start the dashboard server on a daemon thread; returns push()."""
   server = ThreadingHTTPServer(("127.0.0.1", port), _Handler)
   threading.Thread(target=server.serve_forever, daemon=True).start()
   print(f"dashboard: http://localhost:{port}", flush=True)
   return push
