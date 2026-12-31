"""Opt-in background event logger for `muse-cli acp` (fork-only diagnostic).

Opens dedicated read-only Gateway subscriptions (`activity.subscribe`,
`computer.subscribe`, and `chat.subscribe` following the active session) so
they never share a Noise decryptor with `acp.Server._gw`. Writes timestamped
JSONL to `~/.config/muse-cli/acp-events.jsonl` (mode 0600, rotates once at
10 MB to `.1`). Disabled by default; set `MUSE_ACP_EVENT_LOG=1` (or a file
path) to enable.
"""
import datetime
import json
import os
import sys
import threading
import time

from . import cli
from .gateway import AuthError, error_text

MAX_LOG_BYTES = 10 * 1024 * 1024
BACKOFF_MAX = 60
ACTIVITY_CAPABILITIES = ["ACTIVITY_FEED_GOALS", "ACTIVITY_FEED_GOAL_ACTIONS_LAZY"]
_OFF = ("0", "false", "no", "off")
_ON = ("1", "true", "yes", "on")
_UNSET = object()


def resolve_log_path(env_val=None, config_dir=None):
    raw = os.environ.get("MUSE_ACP_EVENT_LOG") if env_val is None else env_val
    base = cli.CONFIG_DIR if config_dir is None else config_dir
    if raw is None or not raw.strip():
        return None
    val = raw.strip()
    if val.lower() in _OFF:
        return None
    if val.lower() in _ON:
        return os.path.join(base, "acp-events.jsonl")
    return os.path.expanduser(val)


def from_env(cfg_fn, config_dir=None):
    path = resolve_log_path(config_dir=config_dir)
    if path is None:
        return None
    return EventTap(path, cfg_fn)


def compact_payload(source, data):
    """Trim bulky historical snapshots so long-running logs stay readable."""
    if not isinstance(data, dict):
        return data
    if source == "chat.subscribe" and data.get("event") == "approvals.snapshot":
        p = data.get("payload")
        if isinstance(p, dict) and isinstance(p.get("recent_approvals"), list):
            slim = dict(p)
            slim["recent_approvals_count"] = len(p["recent_approvals"])
            slim.pop("recent_approvals", None)
            out = dict(data)
            out["payload"] = slim
            return out
    return data


def _now_iso():
    return datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]


class _JsonlWriter:
    def __init__(self, path, max_bytes=MAX_LOG_BYTES):
        self.path = path
        self.max_bytes = max_bytes
        self.lock = threading.Lock()
        self.fh = None

    def _open_locked(self):
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        if os.path.exists(self.path) and os.path.getsize(self.path) >= self.max_bytes:
            os.replace(self.path, self.path + ".1")
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.fchmod(fd, 0o600)
        except OSError:
            pass
        self.fh = os.fdopen(fd, "a", encoding="utf-8")

    def write(self, obj):
        line = json.dumps(obj, ensure_ascii=False, default=str) + "\n"
        with self.lock:
            if self.fh is None:
                self._open_locked()
            elif os.path.exists(self.path) and os.path.getsize(self.path) >= self.max_bytes:
                self.fh.close()
                self.fh = None
                self._open_locked()
            self.fh.write(line)
            self.fh.flush()

    def close(self):
        with self.lock:
            if self.fh is not None:
                try:
                    self.fh.close()
                except OSError:
                    pass
                self.fh = None


class _StreamWorker:
    def __init__(self, source, body, cfg_fn, connect_fn, writer, session_label):
        self.source = source
        self.body = body
        self.cfg_fn = cfg_fn
        self.connect_fn = connect_fn
        self.writer = writer
        self.session_label = session_label
        self.stop_ev = threading.Event()
        self._gw_lock = threading.Lock()
        self._gw = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.stop_ev.set()
        with self._gw_lock:
            gw, self._gw = self._gw, None
        if gw is not None:
            try:
                gw.close()
            except Exception:
                pass

    def _emit(self, kind, payload):
        try:
            self.writer.write({
                "ts": _now_iso(),
                "source": self.source,
                "session": self.session_label,
                "kind": kind,
                "payload": compact_payload(self.source, payload),
            })
        except OSError as e:
            print(f"[event-tap] write error ({self.source}): {e}", file=sys.stderr)

    def _run(self):
        backoff = 0
        while not self.stop_ev.is_set():
            gw = None
            try:
                gw = self.connect_fn(self.cfg_fn())
                with self._gw_lock:
                    if self.stop_ev.is_set():
                        gw.close()
                        return
                    self._gw = gw
                backoff = 0
                self._emit("status", {"state": "connected", "body": self.body})

                def on_record(raw):
                    text = raw.decode("utf-8", "replace")
                    try:
                        data = json.loads(text)
                    except ValueError:
                        data = {"raw": text}
                    self._emit("event", data)

                gw.subscribe_raw(
                    self.source,
                    body=self.body,
                    max_records=100000,
                    idle_timeout=600,
                    overall_timeout=3600,
                    on_record=on_record,
                )
            except AuthError as e:
                self._emit("error", {"auth": True, "error": str(e)})
                return
            except Exception as e:
                if self.stop_ev.is_set():
                    return
                backoff = min(BACKOFF_MAX, backoff * 2 or 2)
                self._emit("error", {"error": error_text(e), "retry_in": backoff})
                self.stop_ev.wait(backoff)
            finally:
                with self._gw_lock:
                    if self._gw is gw:
                        self._gw = None
                if gw is not None:
                    try:
                        gw.close()
                    except Exception:
                        pass


class EventTap:
    """Manages isolated background subscription threads for `muse-cli acp`."""

    def __init__(self, log_path, cfg_fn, connect_fn=None, max_bytes=MAX_LOG_BYTES):
        self.log_path = log_path
        self.cfg_fn = cfg_fn
        self.connect_fn = connect_fn or cli.connect
        self.writer = _JsonlWriter(log_path, max_bytes=max_bytes)
        self._lock = threading.Lock()
        self._started = False
        self._closed = False
        self._global_workers = []
        self._chat_worker = None
        self._chat_sid = _UNSET

    def start(self):
        with self._lock:
            if self._started or self._closed:
                return
            self._started = True
            print(f"[event-tap] logging VM events to {self.log_path} (MUSE_ACP_EVENT_LOG=0 to disable)", file=sys.stderr)
            for source, body in (
                ("activity.subscribe", {"capabilities": list(ACTIVITY_CAPABILITIES)}),
                ("computer.subscribe", {}),
            ):
                w = _StreamWorker(source, body, self.cfg_fn, self.connect_fn, self.writer, None)
                self._global_workers.append(w)
                w.start()
            sid = None if self._chat_sid is _UNSET else self._chat_sid
            self._start_chat_locked(sid)

    def _start_chat_locked(self, gw_sid):
        body = {"capabilities": ["chat_cancel", "delta_stream"]}
        if gw_sid:
            body["session_id"] = gw_sid
        w = _StreamWorker(
            "chat.subscribe",
            body,
            self.cfg_fn,
            self.connect_fn,
            self.writer,
            gw_sid or "main",
        )
        self._chat_worker = w
        w.start()

    def watch_session(self, gw_sid):
        old = None
        with self._lock:
            if self._closed or self._chat_sid == gw_sid:
                return
            self._chat_sid = gw_sid
            if not self._started:
                return
            old = self._chat_worker
            self._start_chat_locked(gw_sid)
        if old is not None:
            old.stop()

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            workers = list(self._global_workers)
            if self._chat_worker is not None:
                workers.append(self._chat_worker)
            self._global_workers = []
            self._chat_worker = None
        for w in workers:
            w.stop()
        for w in workers:
            w.thread.join(timeout=1.5)
        self.writer.close()
