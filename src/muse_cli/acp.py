"""Agent Client Protocol (ACP) v1 JSON-RPC 2.0 server over NDJSON stdio.

Exposes the user's personal muse.ai agent to ACP clients (such as
Zed, JetBrains, or other ACP hosts). Uses one unary Gateway consumer on
the main event loop plus isolated background chat.subscribe and
activity.subscribe Gateways for live status, tool calls, token deltas, and
approvals; session/prompt never blocks so session/cancel, multi-session
polling, and out-of-turn updates run concurrently.
"""
import codecs
import contextlib
import datetime
import json
import math
import os
import queue
import stat
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid

from curl_cffi import CurlError

from . import __version__, bridge, chat, cli
from .gateway import AuthError, GatewayError, error_text, is_timeout

PROTOCOL_VERSION = 1
MAIN_SESSION_ID = "main"
STATIC_MODEL_OPTION = [{
    "id": "model",
    "name": "Model",
    "category": "model",
    "type": "select",
    "currentValue": "muse/muse",
    "options": [{"value": "muse/muse", "name": "Muse"}],
}]

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603
AUTH_ERROR = -32001
GATEWAY_ERROR = -32002
TIMEOUT_ERROR = -32003
REQUEST_CANCELLED = -32800

DEFAULT_SETTLE = 3.0
MAX_SETTLE = 86400.0
WAIT = chat.WAIT
MAX_WAIT = 1800.0
STREAM_DEBOUNCE = 0.5
SEND_POLL = 1.0
IDLE_POLL = 8.0
APPROVAL_POLL = bridge.APPROVAL_POLL
HISTORY_LIMIT = 40
MAX_HISTORY_PAGES = 25
POLL_LIMIT = 20
MAX_INLINE_BYTES = 65536
MAX_DIR_ENTRIES = 100
MAX_POLL_FAILURES = 3
MAX_PENDING = 64
MAX_TOOLS = 256
EMPTY_IDLE_TTL = 15.0
BACKOFF_MAX = bridge.BACKOFF_MAX
ACTIVITY_CAPABILITIES = ("ACTIVITY_FEED_GOALS", "ACTIVITY_FEED_GOAL_ACTIONS_LAZY")
_ACTIVITY_TARGET = "__activity__"
_TOOL_STATUS_MAP = {
    "RUNNING": "in_progress",
    "IN_PROGRESS": "in_progress",
    "PENDING": "pending",
    "QUEUED": "pending",
    "SUCCESS": "completed",
    "COMPLETED": "completed",
    "DONE": "completed",
    "FAILED": "failed",
    "ERROR": "failed",
    "CANCELLED": "failed",
    "CANCELED": "failed",
}
_TRANSIENT_NET = (CurlError, OSError)
_RETRYABLE_GATEWAY_STATUS = (502, 503, 504)
_LOAD_RETRY_DELAYS = (1.0, 2.0, 3.0)
_UNSET = object()


class BadParams(Exception):
    pass


def _parse_settle():
    raw = os.environ.get("MUSE_ACP_SETTLE")
    if raw is None or not raw.strip():
        return DEFAULT_SETTLE
    try:
        val = float(raw)
        return val if math.isfinite(val) and 0 <= val <= MAX_SETTLE else DEFAULT_SETTLE
    except ValueError:
        return DEFAULT_SETTLE


def _reject_json_constant(val):
    raise ValueError(f"invalid JSON constant: {val}")


def _iso_ms(ms):
    if not isinstance(ms, (int, float)) or isinstance(ms, bool) or not math.isfinite(ms) or ms <= 0:
        return None
    try:
        dt = datetime.datetime.fromtimestamp(ms / 1000.0, tz=datetime.timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(ms) % 1000:03d}Z"
    except (OSError, OverflowError, ValueError):
        return None


def _gw_sid(acp_id):
    return None if acp_id == MAIN_SESSION_ID else acp_id


def _display_text_ready(ev):
    return bridge._payload(ev).get("display_text_ready") is not False


def _is_final_message(m, ev):
    return m["final"] and (m["role"] != "assistant" or _display_text_ready(ev))


def _is_pending_assistant(ev):
    return ev.get("event_name") == "message.assistant" and (
        not _display_text_ready(ev) or not bridge._payload(ev).get("status")
    )


def _req_str(params, key):
    val = params.get(key)
    if not isinstance(val, str) or not val:
        raise BadParams(f"'{key}' must be a non-empty string")
    return val


def _norm_abs_cwd(val):
    if not isinstance(val, str) or not val or "\x00" in val or not os.path.isabs(val):
        return None
    return os.path.normpath(val)


def _opt_abs_cwd(params, key="cwd"):
    val = params.get(key)
    if val is None:
        return None
    norm = _norm_abs_cwd(val)
    if norm is None:
        raise BadParams(f"'{key}' must be an absolute path string")
    return norm


def _cwd_key(path):
    return os.path.normcase(path)


@contextlib.contextmanager
def _file_lock(path):
    lock_path = f"{path}.lock"
    parent = os.path.dirname(os.path.abspath(lock_path)) or "."
    os.makedirs(parent, exist_ok=True)
    with open(lock_path, "a+b") as fh:
        if os.name == "nt":
            import msvcrt
            fh.seek(0)
            if os.fstat(fh.fileno()).st_size == 0:
                fh.write(b"\0")
                fh.flush()
            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                try:
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
        else:
            import fcntl
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _read_json_map(path, warn=False, strict=False):
    if not path:
        return {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        if warn:
            print(f"warning: could not read {path}: {e}", file=sys.stderr)
        if strict:
            raise
        return {}
    if not isinstance(data, dict):
        if warn:
            print(f"warning: expected JSON object in {path}", file=sys.stderr)
        if strict:
            raise ValueError(f"expected JSON object in {path}")
        return {}
    return data


def _update_json_map(path, mutate_fn, warn=True):
    with _file_lock(path):
        data = _read_json_map(path, warn=warn, strict=True)
        if mutate_fn(data):
            cli._write_atomic(
                path,
                json.dumps(data, indent=2, sort_keys=True).encode("utf-8"),
            )
        return data


def _sorted_history_events(by_seq, no_seq):
    return sorted(
        [*by_seq.values(), *no_seq.values()],
        key=lambda e: bridge._num(e.get("seq")) or 0,
    )


class _PendingLoad:
    def __init__(self, rpc_id, acp_id, gw_sid, cwd=None):
        self.rpc_id = rpc_id
        self.acp_id = acp_id
        self.gw_sid = gw_sid
        self.cwd = cwd
        self.by_seq = {}
        self.no_seq = {}
        self.before_seq = None
        self.pages = 0
        self.retries = 0
        self.retry_at = None

    def sorted_events(self):
        return _sorted_history_events(self.by_seq, self.no_seq)


def _merge_history_page(page, by_seq, no_seq):
    seqs = []
    for ev in page:
        if not isinstance(ev, dict):
            continue
        seq = bridge._num(ev.get("seq"))
        if seq is not None and seq > 0:
            # Keep the newest snapshot when overlapping pages share a seq.
            by_seq.setdefault(seq, ev)
            seqs.append(seq)
        else:
            mid = ev.get("message_id")
            key = mid if isinstance(mid, str) and mid else json.dumps(ev, sort_keys=True)
            no_seq.setdefault(key, ev)
    return seqs


class _InFlightTurn:
    def __init__(self, rpc_id, baseline, deadline, hard_deadline=None):
        self.rpc_id = rpc_id
        self.baseline = baseline
        self.deadline = deadline
        self.hard_deadline = deadline if hard_deadline is None else hard_deadline
        self.last_reply_seq = 0
        self.delta_done_seq = 0
        self.task_completed = False

    def set_deadline(self, target):
        self.deadline = min(self.hard_deadline, target)

    def extend_deadline(self, target):
        self.deadline = min(self.hard_deadline, max(self.deadline, target))


class _SessionState:
    def __init__(self, acp_id, gw_sid, lazy=False):
        self.acp_id = acp_id
        self.gw_sid = gw_sid
        self.lazy = lazy
        # Maps pending assistant seq -> last observed poll text snapshot.
        self.pending = {}
        self.draft_texts = {}
        self.stream_poll_drafts = {}
        self.delta_msg_ids = {}
        self.delta_texts = {}
        self.delta_seqs = {}
        self.text_sealed = set()
        self.floor = 0
        self.scanned = 0
        self.primed = False
        self.poll_failures = 0
        self.last_activity = None
        self.last_subagent_count = 0
        self.emitted_tools = {}
        self.active_goal_ids = set()
        self.turn = None
        self.next_poll = 0.0

    def max_seq(self):
        return max([self.floor, *self.pending])

    def _drop_pending(self, seq):
        self.pending.pop(seq, None)
        self.draft_texts.pop(seq, None)
        self.stream_poll_drafts.pop(seq, None)
        self.delta_msg_ids.pop(seq, None)
        self.delta_texts.pop(seq, None)
        self.delta_seqs.pop(seq, None)
        self.text_sealed.discard(seq)

    def _cap_pending(self):
        while len(self.pending) > MAX_PENDING:
            self._drop_pending(min(self.pending))

    def prime(self, events):
        self.primed = True
        for ev in events:
            seq = bridge._num(ev.get("seq")) or 0
            self.floor = max(self.floor, seq)
            if _is_pending_assistant(ev):
                m = bridge.to_message(ev)
                self.pending[seq] = m["text"] if m is not None else ""
            else:
                self._drop_pending(seq)
        self._cap_pending()


def _resolve_resource_link(uri):
    if not isinstance(uri, str) or not uri:
        raise BadParams("attached resource_link is missing a URI")
    parsed = urllib.parse.urlparse(uri)
    if parsed.scheme != "file" or (parsed.netloc and parsed.netloc.lower() != "localhost"):
        raise BadParams(f"unsupported resource_link URI (only file:// is supported in v1): {uri}")
    if parsed.path.startswith("//"):
        raise BadParams(f"unsupported resource_link URI (remote/UNC paths are not supported in v1): {uri}")
    try:
        path = urllib.request.url2pathname(parsed.path)
    except (OSError, ValueError) as e:
        raise BadParams(f"invalid resource_link URI '{uri}': {e}") from None
    if path.startswith(("\\\\", "//", "\\/", "/\\")):
        raise BadParams(f"unsupported resource_link URI (remote/UNC paths are not supported in v1): {uri}")
    if not path or not os.path.isabs(path):
        raise BadParams(f"attached resource_link must be an absolute file:// URI: {uri}")
    if "\x00" in path:
        raise BadParams(f"invalid resource_link path containing NUL byte: {uri}")
    try:
        st = os.stat(path)
        if stat.S_ISDIR(st.st_mode):
            entries = sorted(os.listdir(path))
            shown = entries[:MAX_DIR_ENTRIES]
            body = "\n".join(shown)
            if len(entries) > len(shown):
                body += f"\n... (truncated: showing {len(shown)} of {len(entries)} entries)"
            return f'<attached_directory path="{path}">\n{body}\n</attached_directory>'
        if not stat.S_ISREG(st.st_mode):
            raise BadParams(f"cannot attach non-regular file '{path}'")
        # O_NONBLOCK prevents hanging the single-threaded loop if swapped to a FIFO.
        flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
        fd = os.open(path, flags)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise BadParams(f"cannot attach non-regular file '{path}'")
        except BaseException:
            os.close(fd)
            raise
        with os.fdopen(fd, "rb") as fh:
            raw = fh.read(MAX_INLINE_BYTES + 1)
    except BadParams:
        raise
    except (OSError, ValueError) as e:
        raise BadParams(f"could not read attached path '{path}': {getattr(e, 'strerror', None) or e}") from None
    truncated = len(raw) > MAX_INLINE_BYTES
    if truncated:
        raw = raw[:MAX_INLINE_BYTES]
    if b"\x00" in raw:
        raise BadParams(f"cannot attach binary file '{path}': binary/image upload is not supported in v1.")
    try:
        if truncated:
            text = codecs.getincrementaldecoder("utf-8")("strict").decode(raw, final=False)
        else:
            text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise BadParams(f"cannot attach binary or non-UTF-8 file '{path}': binary/image upload is not supported in v1.") from None
    if truncated:
        text += f"\n... (truncated at {MAX_INLINE_BYTES // 1024} KB)"
    return f'<attached_file path="{path}">\n{text}\n</attached_file>'


def _perm_kind(kind):
    k = (kind or "").lower()
    if k in ("allow_once", "allow"):
        return "allow_once"
    if k in ("allow_always", "allow_always_scoped"):
        return "allow_always"
    if k in ("deny", "deny_once", "reject", "reject_once"):
        return "reject_once"
    if k in ("deny_always", "reject_always"):
        return "reject_always"
    return "allow_once" if "allow" in k else "reject_once"


def _pos_int(val):
    return isinstance(val, int) and not isinstance(val, bool) and val > 0


def _non_neg_int(val):
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def _close_quiet(gw):
    if gw is not None:
        try:
            gw.close()
        except Exception:
            pass


def _strip_placeholders(text, m):
    if m.get("choices"):
        text = bridge._WIDGET_RE.sub("", text)
    if m.get("files"):
        text = bridge._UPLOAD_RE.sub("", text)
    return text


def _separate_rewrite(prev, full, out_text):
    if out_text and prev.strip() and out_text == full and not prev.endswith("\n\n"):
        return ("\n" if prev.endswith("\n") else "\n\n") + out_text
    return out_text


def _delta_tail(prev, full):
    if not full:
        return ""
    if not prev:
        return full
    if full.startswith(prev):
        return full[len(prev):]
    if prev.endswith(full):
        return ""
    prev_l = prev.lstrip()
    full_l = full.lstrip()
    if prev_l and full_l.startswith(prev_l):
        return full_l[len(prev_l):]
    prev_s = prev_l.rstrip()
    full_s = full_l.rstrip()
    if not full_s:
        return ""
    if not prev_s:
        return full
    if full_s == prev_s or prev_s.endswith(full_s):
        return ""
    return full


def _extract_delta_done_text(payload, match_id):
    tr = payload.get("transcript")
    if not isinstance(tr, dict):
        return ""
    msgs = tr.get("messages")
    if not isinstance(msgs, list):
        return ""
    for msg in reversed(msgs):
        if not isinstance(msg, dict) or msg.get("role") != "assistant":
            continue
        if match_id and msg.get("id") and msg.get("id") != match_id:
            continue
        content = msg.get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts = [
                b.get("text") for b in content
                if isinstance(b, dict) and b.get("type") == "text" and isinstance(b.get("text"), str)
            ]
            if parts:
                return "".join(parts)
    return ""


def _tool_kind(icon, title):
    if icon == "web_search":
        return "search"
    if icon == "file_updated":
        return "edit"
    low = title.lower()
    if low.startswith(("searching ", "found ")):
        return "search"
    if low.startswith(("opening page ", "opened ")):
        return "fetch"
    return "other"


def _normalize_goal_action(action):
    if not isinstance(action, dict):
        return None
    call_id = action.get("id")
    if not isinstance(call_id, str) or not call_id:
        return None
    title = bridge._plain(action.get("title"))
    if not title:
        return None
    title = bridge._plain(title.removeprefix("Running:"))
    if not title:
        return None
    icon = str(action.get("icon") or "").strip().lower()
    kind = _tool_kind(icon, title)
    if _pos_int(action.get("agent_depth")):
        title = f"[subagent] {title}"
    raw_status = str(action.get("status") or "").strip().upper()
    status = _TOOL_STATUS_MAP.get(raw_status, "in_progress")
    subtitle = bridge._plain(action.get("subtitle"))
    if subtitle.lower() == "in progress":
        subtitle = ""
    return call_id, status, title, kind, subtitle


def _approval_message(row, include_details=False):
    parts = [row["title"]]
    summary = row.get("summary")
    if summary and summary != row["title"]:
        parts.append(summary)
    elif row.get("action") and row["action"] != row["title"]:
        parts.append(row["action"])
    if include_details:
        for detail in row.get("details") or []:
            if isinstance(detail, dict):
                label, value = detail.get("label"), detail.get("value")
                if label and value:
                    parts.append(f"{label}: {value}")
    return "\n".join(parts)


class _StreamWorker:
    def __init__(self, acp_id, gw_sid, gen, cfg_fn, connect_fn, emit_fn, method="chat.subscribe", body=None):
        self.acp_id = acp_id
        self.gw_sid = gw_sid
        self.gen = gen
        self.cfg_fn = cfg_fn
        self.connect_fn = connect_fn
        self.emit_fn = emit_fn
        self.method = method
        self.body = body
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
        _close_quiet(gw)

    def _run(self):
        backoff = 0
        if self.body is None:
            body = {"capabilities": ["chat_cancel", "delta_stream"]}
            if self.gw_sid:
                body["session_id"] = self.gw_sid
        else:
            body = dict(self.body)
        while not self.stop_ev.is_set():
            gw = None
            try:
                gw = self.connect_fn(self.cfg_fn())
                with self._gw_lock:
                    if self.stop_ev.is_set():
                        _close_quiet(gw)
                        return
                    self._gw = gw
                self.emit_fn(("connected", self.acp_id, self.gen, None))

                def on_record(raw):
                    nonlocal backoff
                    if self.stop_ev.is_set():
                        return
                    backoff = 0
                    try:
                        data = json.loads(raw.decode("utf-8", "replace"))
                    except ValueError:
                        return
                    if isinstance(data, dict):
                        self.emit_fn(("event", self.acp_id, self.gen, data))

                gw.subscribe_raw(
                    self.method,
                    body=body,
                    max_records=100000,
                    idle_timeout=600,
                    overall_timeout=3600,
                    on_record=on_record,
                )
            except AuthError as e:
                if not self.stop_ev.is_set():
                    self.emit_fn(("auth_error", self.acp_id, self.gen, e))
                return
            except Exception as e:
                if self.stop_ev.is_set():
                    return
                print(f"stream error ({self.acp_id}): {error_text(e)}", file=sys.stderr)
            finally:
                with self._gw_lock:
                    if self._gw is gw:
                        self._gw = None
                _close_quiet(gw)
            if self.stop_ev.is_set():
                return
            backoff = min(BACKOFF_MAX, backoff * 2 or 2)
            self.emit_fn(("error", self.acp_id, self.gen, backoff))
            self.stop_ev.wait(backoff)


class _EventStream:
    """Dedicated background subscription consumer pushing into a Queue."""

    def __init__(self, cfg_fn, connect_fn, method="chat.subscribe", body=None):
        self.cfg_fn = cfg_fn
        self.connect_fn = connect_fn
        self.method = method
        self.body = body
        self.q = queue.Queue()
        self._lock = threading.Lock()
        self._worker = None
        self._target = _UNSET
        self._gen = 0
        self._closed = False
        self._auth_failed = False
        self.connected = False
        self._wake_fn = None
        self._wake_pending = False

    def set_wake(self, fn):
        with self._lock:
            self._wake_fn = fn

    def _enqueue(self, item):
        self.q.put(item)
        wake = None
        with self._lock:
            if self._wake_fn is not None and not self._wake_pending:
                self._wake_pending = True
                wake = self._wake_fn
        if wake is not None:
            try:
                wake()
            except Exception:
                pass

    def drain(self):
        with self._lock:
            self._wake_pending = False
        items = []
        while True:
            try:
                items.append(self.q.get_nowait())
            except queue.Empty:
                return items

    def has_target(self):
        with self._lock:
            return self._target is not _UNSET

    def is_watching(self, acp_id):
        with self._lock:
            return self.connected and self._target == acp_id

    def watch(self, acp_id, gw_sid=_UNSET):
        if gw_sid is _UNSET:
            gw_sid = _gw_sid(acp_id)
        with self._lock:
            if self._closed or self._auth_failed:
                return
            if self._target == acp_id:
                return
            self._target = acp_id
            self._gen += 1
            gen = self._gen
            old, self._worker = self._worker, None
            self.connected = False
        if old is not None:
            old.stop()
        if acp_id is None:
            return
        with self._lock:
            if self._closed or self._auth_failed or gen != self._gen:
                return
            worker = _StreamWorker(
                acp_id,
                gw_sid,
                gen,
                self.cfg_fn,
                self.connect_fn,
                self._enqueue,
                method=self.method,
                body=self.body,
            )
            self._worker = worker
            worker.start()

    def stop(self):
        old = None
        with self._lock:
            self._target = _UNSET
            self._gen += 1
            self.connected = False
            old, self._worker = self._worker, None
        if old is not None:
            old.stop()

    def reset_auth(self):
        with self._lock:
            self._auth_failed = False

    def mark_auth_failed(self):
        with self._lock:
            self._auth_failed = True
            self.connected = False

    def is_current(self, gen):
        with self._lock:
            return gen == self._gen

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._target = _UNSET
            self._gen += 1
            self.connected = False
            old, self._worker = self._worker, None
        if old is not None:
            old.stop()
            old.thread.join(timeout=1.5)


class Server:
    """Single-threaded ACP JSON-RPC actor with one unary Gateway and optional chat.subscribe worker."""

    send_poll = SEND_POLL
    idle_poll = IDLE_POLL
    approval_poll = APPROVAL_POLL
    wait = WAIT

    def __init__(self, send, clock=time.monotonic, connect=None, cfg=None, settle=None,
                 cwd_file=None, stream_connect=None, activity_connect=None, stream_debounce=STREAM_DEBOUNCE,
                 max_wait=MAX_WAIT, tap=None, alias_file=None):
        self.send = send
        self.clock = clock
        self.connect_fn = connect or cli.connect
        self.cfg = cfg
        self.settle = _parse_settle() if settle is None else settle
        self.cwd_file = cwd_file
        self.stream_debounce = stream_debounce
        self.max_wait = max_wait
        self._stream = _EventStream(self.config, stream_connect) if stream_connect is not None else None
        self._activity = (
            _EventStream(
                self.config,
                activity_connect,
                method="activity.subscribe",
                body={"capabilities": list(ACTIVITY_CAPABILITIES)},
            )
            if activity_connect is not None
            else None
        )
        self._agent_sessions = {}
        self._stream_switch_at = None
        self._tap = tap
        self._alias_file = alias_file
        self._aliases = {}
        self._aliases_rev = {}
        self._load_aliases()
        self._gw = None
        self._auth_err_seq = 0
        self._idle_drop_at = None
        self.reconnect_at = None
        self.backoff = 0
        self.supports_elicitation_form = False
        self._next_client_req_id = 1
        self._pending_client_reqs = {}
        self._next_approvals = 0.0
        self._approval_failures = 0
        self._approval_rows = {}
        self._pending_approvals = {}
        self._resolved_approvals = {}
        self._prompted_choices = set()
        self._last_session_id = None
        self._loads = {}
        self.sessions = {}
        self.titles = {MAIN_SESSION_ID: "main chat"}
        self._cwds = self._load_cwds()
        self._handlers = {
            "initialize": self.h_initialize,
            "session/list": self.h_session_list,
            "session/new": self.h_session_new,
            "session/load": self.h_session_load,
            "session/delete": self.h_session_delete,
            "session/prompt": self.h_session_prompt,
            "session/cancel": self.h_session_cancel,
        }

    def config(self):
        if self.cfg is None:
            self.cfg = cli.load_config()
        return self.cfg

    def gw(self):
        if self._gw is None:
            self._gw = self.connect_fn(self.config())
            was_backed_off = self.reconnect_at is not None or self.backoff > 0
            self._clear_reconnect()
            if was_backed_off:
                now = self.clock()
                for st in self.sessions.values():
                    st.next_poll = now
            self._next_approvals = self.clock() + min(2.0, self.approval_poll)
            self._approval_failures = 0
            self._sync_idle_drop()
            if self._stream is not None:
                self._stream.reset_auth()
            if self._activity is not None:
                self._activity.reset_auth()
            if self.sessions and (self._stream is not None or self._activity is not None):
                self._request_stream_sync(immediate=True)
            if self._tap is not None:
                self._tap.start()
        return self._gw

    def _clear_reconnect(self):
        self.backoff = 0
        self.reconnect_at = None

    def _schedule_reconnect(self):
        if not self.sessions:
            self._clear_reconnect()
            return
        self.backoff = min(BACKOFF_MAX, self.backoff * 2 or 2)
        self.reconnect_at = self.clock() + self.backoff

    def _ensure_reconnect(self):
        if self._gw is None and self.sessions and self.reconnect_at is None:
            self._schedule_reconnect()

    def _sync_idle_drop(self):
        if self.sessions or self._loads:
            self._idle_drop_at = None
            return
        self._clear_reconnect()
        self._idle_drop_at = self.clock() + EMPTY_IDLE_TTL if self._gw is not None else None

    def _stop_stream(self):
        self._stream_switch_at = None
        if self._stream is not None:
            self._stream.stop()
        if self._activity is not None:
            self._activity.stop()

    def drop_gw(self):
        self._idle_drop_at = None
        _close_quiet(self._gw)
        self._gw = None
        if not self.sessions:
            self._stop_stream()

    def _call_retry(self, fn):
        for attempt in range(2):
            gw = self.gw()
            try:
                return fn(gw)
            except _TRANSIENT_NET as exc:
                if is_timeout(exc):
                    raise
                self.drop_gw()
                if attempt == 1:
                    raise

    def close(self):
        self._loads.clear()
        if self._stream is not None:
            self._stream.close()
        if self._activity is not None:
            self._activity.close()
        if self._tap is not None:
            self._tap.close()
        self.drop_gw()

    def _set_wake(self, fn):
        if self._stream is not None:
            self._stream.set_wake(fn)
        if self._activity is not None:
            self._activity.set_wake(fn)

    def _set_aliases_from_map(self, raw):
        aliases = {}
        aliases_rev = {}
        for k, v in raw.items():
            if isinstance(k, str) and k and k != MAIN_SESSION_ID and isinstance(v, str) and v:
                old_k = aliases_rev.get(v)
                if old_k is not None and old_k != k:
                    aliases.pop(old_k, None)
                aliases[k] = v
                aliases_rev[v] = k
        self._aliases = aliases
        self._aliases_rev = aliases_rev

    def _persist_json_map(self, path, mutate_fn, label):
        try:
            return _update_json_map(path, mutate_fn, warn=True)
        except (OSError, ValueError) as exc:
            print(f"warning: could not update {label} ({path}): {exc}", file=sys.stderr)
            return None

    def _load_aliases(self, strict=False):
        if not self._alias_file:
            return
        try:
            raw = _read_json_map(self._alias_file, warn=True, strict=strict)
        except (OSError, ValueError):
            return
        self._set_aliases_from_map(raw)

    def _record_alias(self, acp_id, gw_sid):
        if not acp_id or acp_id == MAIN_SESSION_ID or not gw_sid or acp_id == gw_sid:
            return

        def mutate(data):
            changed = False
            for k in [k for k, v in data.items() if v == gw_sid and k != acp_id]:
                data.pop(k, None)
                changed = True
            if data.get(acp_id) != gw_sid:
                data[acp_id] = gw_sid
                changed = True
            return changed

        if self._alias_file:
            updated = self._persist_json_map(self._alias_file, mutate, "aliases")
            if updated is not None:
                self._set_aliases_from_map(updated)
                return
        if mutate(self._aliases):
            self._set_aliases_from_map(dict(self._aliases))

    def _drop_alias(self, acp_id):
        if self._alias_file:
            updated = self._persist_json_map(
                self._alias_file,
                lambda d: d.pop(acp_id, None) is not None,
                "aliases",
            )
            if updated is not None:
                self._set_aliases_from_map(updated)
                return
        prev = self._aliases.pop(acp_id, None)
        if prev is not None and self._aliases_rev.get(prev) == acp_id:
            self._aliases_rev.pop(prev, None)

    def _resolve_gw_sid(self, acp_id):
        if acp_id == MAIN_SESSION_ID:
            return None
        return self._aliases.get(acp_id, acp_id)

    def _desired_stream_session(self):
        if not self.sessions:
            return None
        if (self._last_session_id in self.sessions
                and not self.sessions[self._last_session_id].lazy
                and self.sessions[self._last_session_id].turn is not None):
            return self._last_session_id
        for acp_id, st in self.sessions.items():
            if not st.lazy and st.turn is not None:
                return acp_id
        if self._last_session_id in self.sessions and not self.sessions[self._last_session_id].lazy:
            return self._last_session_id
        for acp_id, st in self.sessions.items():
            if not st.lazy:
                return acp_id
        return None

    def _request_stream_sync(self, immediate=False):
        if self._stream is None and self._activity is None:
            return
        target = self._desired_stream_session()
        if target is None:
            self._stream_switch_at = None
            return
        if self._activity is not None:
            self._activity.watch(_ACTIVITY_TARGET, None)
        if self._stream is None:
            self._stream_switch_at = None
            return
        if immediate or not self._stream.has_target():
            self._stream_switch_at = None
            self._stream.watch(target, self._resolve_gw_sid(target))
        else:
            self._stream_switch_at = self.clock() + self.stream_debounce

    def _record_agent_session(self, st, agent_id):
        if st is not None and isinstance(agent_id, str) and agent_id:
            self._agent_sessions[agent_id] = st.acp_id

    def _prune_agent_sessions(self, acp_id):
        for aid, mapped in list(self._agent_sessions.items()):
            if mapped == acp_id:
                self._agent_sessions.pop(aid, None)

    def _stream_active_for(self, acp_id):
        return self._stream is not None and self._stream.is_watching(acp_id)

    def _resolve_stream_session(self, acp_id, payload):
        is_thread = payload.get("is_thread")
        if is_thread is False:
            return self.sessions.get(MAIN_SESSION_ID)
        target = payload.get("session_id")
        if isinstance(target, str) and target:
            target = self._aliases_rev.get(target, target)
            if target in self.sessions:
                return self.sessions[target]
            if is_thread is True:
                return None
        return self.sessions.get(acp_id)

    def _maybe_fast_settle(self, st):
        if (
            st.turn is not None
            and st.turn.task_completed
            and st.turn.last_reply_seq > st.turn.baseline
            and st.turn.delta_done_seq >= st.turn.last_reply_seq
            and st.floor >= st.turn.delta_done_seq
            and not any(s > st.turn.baseline for s in st.pending)
            and not any(s > st.turn.baseline for s in st.stream_poll_drafts)
        ):
            self._finish_turn(st, stop_reason="end_turn")

    def _handle_stream_event(self, acp_id, data):
        ev_type = data.get("event")
        payload = data.get("payload")
        if not isinstance(payload, dict):
            return
        if data.get("type") == "res":
            st = self._resolve_stream_session(acp_id, payload)
            self._record_agent_session(st, payload.get("agent_id"))
            return
        if ev_type == "approvals.snapshot":
            self._next_approvals = self.clock() + self._approval_interval()
            self._update_approvals(bridge.normalize_approvals(
                payload, int(time.time() * 1000), loaded_threads=self.sessions))
            return
        st = self._resolve_stream_session(acp_id, payload)
        if st is not None:
            self._record_agent_session(st, payload.get("root_agent_id") or payload.get("agent_id"))
        if ev_type == "service.notice":
            if st is None or st.turn is None:
                st = next((s for s in self.sessions.values() if s.turn is not None), None)
            if st is None or st.turn is None:
                return
            message = str(payload.get("message") or "").strip()
            if not message:
                return
            code = payload.get("code")
            label = f"Service notice ({code}): {message}" if code is not None else f"Service notice: {message}"
            self._emit_chunk(st.acp_id, "agent_thought_chunk", f"notice-{st.turn.baseline}", f"- {label}\n")
            self._extend_inactivity(st)
            return
        if st is None:
            return
        if ev_type == "agent.status":
            if st.turn is None:
                return
            code = str(payload.get("activity_code") or "").strip().lower()
            if code != "working":
                return
            st.turn.task_completed = False
            text = str(payload.get("activity_text") or "").strip()
            if not text or text.lower() == f"is {code}":
                return
            if text == st.last_activity:
                return
            st.last_activity = text
            msg_id = payload.get("message_id") or f"status-{st.turn.baseline}"
            self._emit_chunk(st.acp_id, "agent_thought_chunk", msg_id, f"- {text}\n")
            self._extend_inactivity(st)
            return
        if ev_type == "task.status":
            count = payload.get("active_subagent_count")
            if _non_neg_int(count):
                if count > 0 and count != st.last_subagent_count:
                    st.last_subagent_count = count
                    if st.turn is not None:
                        self._emit_chunk(
                            st.acp_id,
                            "agent_thought_chunk",
                            f"status-{st.turn.baseline}",
                            f"- Active subagents: {count}\n",
                        )
                        self._extend_inactivity(st)
                elif count == 0:
                    st.last_subagent_count = 0
            if st.turn is not None:
                status = str(payload.get("status") or "").strip().lower()
                if status in ("pending_init", "running"):
                    st.turn.task_completed = False
                    self._extend_inactivity(st)
                elif status == "completed":
                    st.turn.task_completed = True
                    self._maybe_fast_settle(st)
            return
        if ev_type == "delta.message_start":
            seq = payload.get("message_seq")
            if _pos_int(seq) and (seq > st.floor or seq in st.pending):
                if seq in st.text_sealed:
                    return
                mid = payload.get("message_id")
                if isinstance(mid, str) and mid:
                    st.delta_msg_ids[seq] = mid
                st.pending.setdefault(seq, "")
                st.delta_texts[seq] = ""
                st.delta_seqs.pop(seq, None)
                st._cap_pending()
                st.last_activity = None
                if st.turn is not None:
                    st.turn.task_completed = False
                    if st.turn.last_reply_seq != 0 and seq > st.turn.last_reply_seq:
                        st.turn.extend_deadline(self.clock() + self.settle)
                self._extend_inactivity(st)
            return
        if ev_type == "delta.text_append":
            seq = payload.get("message_seq")
            text = payload.get("text")
            if _pos_int(seq) and isinstance(text, str) and text and (seq > st.floor or seq in st.pending):
                if seq in st.text_sealed:
                    return
                mid = payload.get("message_id") or st.delta_msg_ids.get(seq) or f"assistant-{seq}"
                st.delta_msg_ids[seq] = mid
                st.pending.setdefault(seq, "")
                dseq = payload.get("seq")
                if _pos_int(dseq):
                    prev_dseq = st.delta_seqs.get(seq)
                    if prev_dseq is not None:
                        if dseq == prev_dseq and st.delta_texts.get(seq, "").endswith(text):
                            self._extend_inactivity(st)
                            return
                        if dseq < prev_dseq:
                            st.delta_texts[seq] = ""
                    st.delta_seqs[seq] = dseq
                buf = st.delta_texts.get(seq, "") + text
                st.delta_texts[seq] = buf
                prev = st.draft_texts.get(seq, "")
                delta = ""
                if not prev or buf.startswith(prev):
                    delta = buf[len(prev):]
                    st.draft_texts[seq] = buf
                st._cap_pending()
                if delta:
                    self._emit_chunk(st.acp_id, "agent_message_chunk", mid, delta)
                if st.turn is not None and st.turn.last_reply_seq != 0 and seq > st.turn.last_reply_seq:
                    st.turn.extend_deadline(self.clock() + self.settle)
                self._extend_inactivity(st)
            return
        if ev_type == "delta.message_done":
            seq = payload.get("message_seq")
            if not _pos_int(seq):
                return
            match_id = payload.get("message_id") or st.delta_msg_ids.get(seq)
            mid = match_id or f"assistant-{seq}"
            if (seq > st.floor or seq in st.pending or seq in st.stream_poll_drafts) and seq not in st.text_sealed:
                prev = st.draft_texts.get(seq, "")
                full = _extract_delta_done_text(payload, match_id)
                if full:
                    out_text = _separate_rewrite(prev, full, _delta_tail(prev, full))
                    st.draft_texts[seq] = full
                    st.delta_texts[seq] = full
                    if out_text:
                        self._emit_chunk(st.acp_id, "agent_message_chunk", mid, out_text)
                    # Keep seq pending until chat.history confirms so choices are never dropped.
                    st.pending.setdefault(seq, "")
                    st.text_sealed.add(seq)
                    st._cap_pending()
            if st.turn is not None and seq > st.turn.baseline:
                st.turn.delta_done_seq = max(st.turn.delta_done_seq, seq)
                self._maybe_fast_settle(st)

    def _extend_inactivity(self, st):
        if st.turn is None or st.turn.last_reply_seq != 0:
            return
        st.turn.extend_deadline(self.clock() + self.wait)

    def _handle_activity_event(self, data):
        if data.get("event") != "activity.updated":
            return
        payload = data.get("payload")
        if not isinstance(payload, dict) or payload.get("type") != "goal":
            return
        details = payload.get("details")
        if not isinstance(details, dict):
            return
        agent_id = details.get("activity_thread_agent_id")
        if not isinstance(agent_id, str) or not agent_id:
            return
        acp_id = self._agent_sessions.get(agent_id)
        st = self.sessions.get(acp_id) if acp_id else None
        if st is None:
            return
        goal = payload.get("goal")
        goal_id = (goal.get("id") if isinstance(goal, dict) else None) or payload.get("message_id")
        if not isinstance(goal_id, str):
            goal_id = None
        goal_status = str(payload.get("status") or "").strip().lower()
        goal_in_turn = st.turn is not None
        if goal_id and goal_in_turn and goal_status in ("", "pending", "running"):
            if len(st.active_goal_ids) >= MAX_PENDING and goal_id not in st.active_goal_ids:
                st.active_goal_ids.pop()
            st.active_goal_ids.add(goal_id)
        allow_new = goal_in_turn or (goal_id is not None and goal_id in st.active_goal_ids)
        actions = details.get("goal_actions")
        if isinstance(actions, list):
            for action in actions:
                parsed = _normalize_goal_action(action)
                if parsed is None:
                    continue
                call_id, status, title, kind, subtitle = parsed
                content = [{"type": "content", "content": {"type": "text", "text": subtitle}}] if subtitle else None
                prev = st.emitted_tools.get(call_id)
                if prev is None:
                    # Emit new tool calls only for the active turn or a goal
                    # started during it (late single-shot SUCCESS frames can
                    # land just after task.status=completed).
                    if not allow_new:
                        continue
                    update = {
                        "sessionUpdate": "tool_call",
                        "toolCallId": call_id,
                        "title": title,
                        "kind": kind,
                        "status": status,
                    }
                    if content is not None:
                        update["content"] = content
                    effective_kind = kind
                else:
                    prev_status, prev_title, prev_kind, prev_subtitle = prev
                    effective_kind = kind if kind != "other" else prev_kind
                    if (status, title, effective_kind, subtitle) == prev:
                        continue
                    update = {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": call_id,
                    }
                    if status != prev_status:
                        update["status"] = status
                    if title != prev_title:
                        update["title"] = title
                    if effective_kind != prev_kind:
                        update["kind"] = effective_kind
                    if content is not None and subtitle != prev_subtitle:
                        update["content"] = content
                    if len(update) == 2:
                        continue
                st.emitted_tools[call_id] = (status, title, effective_kind, subtitle)
                while len(st.emitted_tools) > MAX_TOOLS:
                    st.emitted_tools.pop(next(iter(st.emitted_tools)))
                self._update(st.acp_id, update)
                self._extend_inactivity(st)
        if goal_id and goal_status not in ("", "pending", "running"):
            st.active_goal_ids.discard(goal_id)

    def _drain_one(self, stream, on_event, auth_target_fn=None):
        if stream is None:
            return True
        for kind, acp_id, gen, payload in stream.drain():
            if not stream.is_current(gen):
                continue
            if kind == "connected":
                stream.connected = True
            elif kind == "error":
                stream.connected = False
            elif kind == "auth_error":
                stream.mark_auth_failed()
                target = auth_target_fn(acp_id) if auth_target_fn is not None else None
                self._handle_auth_error(payload, target)
                return False
            elif kind == "event":
                on_event(acp_id, payload)
        return True

    def _drain_stream(self):
        if not self._drain_one(self._stream, self._handle_stream_event, self.sessions.get):
            return
        self._drain_one(self._activity, lambda _acp_id, data: self._handle_activity_event(data))

    def reply(self, rpc_id, result):
        self.send({"jsonrpc": "2.0", "id": rpc_id, "result": result})

    def error(self, rpc_id, code, message, data=None):
        err = {"code": code, "message": message}
        if data is not None:
            err["data"] = data
        self.send({"jsonrpc": "2.0", "id": rpc_id, "error": err})

    def notify(self, method, params):
        self.send({"jsonrpc": "2.0", "method": method, "params": params})

    def _send_client_request(self, method, params, on_response, session_id=None):
        req_id = f"muse-{self._next_client_req_id}"
        self._next_client_req_id += 1
        self._pending_client_reqs[req_id] = {
            "on_response": on_response,
            "session_id": session_id,
        }
        self.send({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params})
        return req_id

    def _handle_client_response(self, rpc_id, msg):
        if not isinstance(rpc_id, str):
            return
        entry = self._pending_client_reqs.pop(rpc_id, None)
        if entry is None:
            return
        try:
            entry["on_response"](msg.get("result"), msg.get("error"))
        except Exception as exc:
            print(f"client response {rpc_id} error: {type(exc).__name__}: {exc}", file=sys.stderr)

    def _error_response(self, rpc_id, exc, schedule_reconnect=True):
        if isinstance(exc, BadParams):
            self.error(rpc_id, INVALID_PARAMS, str(exc))
            return
        if isinstance(exc, AuthError):
            self.drop_gw()
            self._clear_reconnect()
            self._fail_all_turns(exc, schedule_reconnect=False)
            self._fail_all_loads(exc)
            self.error(rpc_id, AUTH_ERROR, f"auth error: {exc} (run `muse-cli auth export`)")
            return
        if isinstance(exc, GatewayError):
            if schedule_reconnect:
                self._ensure_reconnect()
            if self._gw is None and not self.sessions:
                self._fail_all_loads(exc)
            code, msg = bridge.server_reason(exc)
            detail = msg or str(exc)
            data = {"status": exc.status}
            if code:
                data["code"] = code
            self.error(rpc_id, GATEWAY_ERROR, detail, data=data)
            return
        if isinstance(exc, TimeoutError):
            if schedule_reconnect:
                self._ensure_reconnect()
            self.error(rpc_id, TIMEOUT_ERROR, str(exc))
            return
        if isinstance(exc, _TRANSIENT_NET):
            self.drop_gw()
            if schedule_reconnect:
                self._schedule_reconnect()
            if self._gw is None and not self.sessions:
                self._fail_all_loads(exc)
            code = TIMEOUT_ERROR if is_timeout(exc) else GATEWAY_ERROR
            self.error(rpc_id, code, error_text(exc))
            return
        self.drop_gw()
        self._fail_all_turns(exc, schedule_reconnect=False)
        self._fail_all_loads(exc)
        self.error(rpc_id, INTERNAL_ERROR, f"{type(exc).__name__}: {exc}")

    def handle_line(self, raw):
        try:
            msg = json.loads(raw, parse_constant=_reject_json_constant)
        except ValueError as e:
            self.error(None, PARSE_ERROR, f"Parse error: {e}")
            return
        if not isinstance(msg, dict):
            self.error(None, INVALID_REQUEST, "Invalid Request: expected object")
            return
        has_id = "id" in msg
        rpc_id = msg.get("id")
        if has_id and "method" not in msg and ("result" in msg or "error" in msg):
            self._handle_client_response(rpc_id, msg)
            return
        method = msg.get("method")
        if not isinstance(method, str) or not method:
            if has_id:
                self.error(rpc_id, INVALID_REQUEST, "Invalid Request: missing method")
            return
        params = msg.get("params")
        if params is None:
            params = {}
        elif not isinstance(params, dict):
            if has_id:
                self.error(rpc_id, INVALID_PARAMS, "Invalid params: expected object")
            return
        handler = self._handlers.get(method)
        if handler is None:
            if has_id:
                self.error(rpc_id, METHOD_NOT_FOUND, f"Method not found: {method}")
            return
        try:
            result = handler(params, rpc_id if has_id else None)
        except Exception as exc:
            if has_id:
                self._error_response(rpc_id, exc)
            else:
                print(f"notification {method} error: {type(exc).__name__}: {error_text(exc)}", file=sys.stderr)
            return
        if has_id and result is not _DEFERRED:
            self.reply(rpc_id, result)

    def h_initialize(self, params, rpc_id):
        # Never connect to the Gateway during initialize: auth expiry must not
        # look like a startup crash to ACP clients.
        caps = params.get("clientCapabilities")
        elic = caps.get("elicitation") if isinstance(caps, dict) else None
        self.supports_elicitation_form = isinstance(elic, dict) and isinstance(elic.get("form"), dict)
        return {
            "protocolVersion": PROTOCOL_VERSION,
            "agentInfo": {
                "name": "muse",
                "title": "Muse",
                "version": __version__,
            },
            "agentCapabilities": {
                "loadSession": True,
                "sessionCapabilities": {
                    "list": {},
                    "delete": {},
                },
                "promptCapabilities": {
                    "image": False,
                    "audio": False,
                    "embeddedContext": False,
                },
            },
        }

    def _ensure_session(self, acp_id):
        st = self.sessions.get(acp_id)
        if st is None:
            st = _SessionState(acp_id, self._resolve_gw_sid(acp_id))
            self.sessions[acp_id] = st
        self._last_session_id = acp_id
        if self._tap is not None:
            self._tap.watch_session(st.gw_sid)
        self._sync_idle_drop()
        return st

    def _normalize_cwds(self, data):
        out = {}
        for k, v in data.items():
            norm = _norm_abs_cwd(v)
            if isinstance(k, str) and k and norm is not None:
                out[k] = norm
        return out

    def _load_cwds(self, strict=False):
        if not self.cwd_file:
            return {}
        raw = _read_json_map(self.cwd_file, warn=True, strict=strict)
        return self._normalize_cwds(raw)

    def _refresh_cwds(self):
        if not self.cwd_file:
            return
        try:
            self._cwds = self._load_cwds(strict=True)
        except (OSError, ValueError):
            pass

    def _set_cwd(self, acp_id, cwd):
        if self.cwd_file:
            def mutate(data):
                if data.get(acp_id) == cwd:
                    return False
                data[acp_id] = cwd
                return True

            updated = self._persist_json_map(self.cwd_file, mutate, "cwds")
            if updated is not None:
                self._cwds = self._normalize_cwds(updated)
                return
        self._cwds[acp_id] = cwd

    def _drop_cwd(self, acp_id):
        if self.cwd_file:
            updated = self._persist_json_map(
                self.cwd_file,
                lambda d: d.pop(acp_id, None) is not None,
                "cwds",
            )
            if updated is not None:
                self._cwds = self._normalize_cwds(updated)
                return
        self._cwds.pop(acp_id, None)

    def h_session_list(self, params, rpc_id):
        filter_cwd = _opt_abs_cwd(params)
        filter_key = _cwd_key(filter_cwd) if filter_cwd is not None else None
        fallback_cwd = os.getcwd()
        self._refresh_cwds()
        self._load_aliases(strict=True)
        try:
            d = self._call_retry(lambda gw: gw.call_json("sessions.list"))
        finally:
            self._sync_idle_drop()
        raw_by_id = {}
        rows = []
        for s in d.get("sessions", []):
            if s.get("archived"):
                continue
            r = bridge.to_session(s)
            rows.append(r)
            if r["session_id"] is not None:
                raw_by_id[r["session_id"]] = s
        out = []
        for r in bridge.sort_sessions(rows):
            if r["session_id"] is None:
                acp_id = MAIN_SESSION_ID
                title = "main chat"
            else:
                gw_sid = r["session_id"]
                acp_id = self._aliases_rev.get(gw_sid, gw_sid)
                raw_title = (raw_by_id.get(gw_sid) or {}).get("title")
                title = raw_title.strip() if isinstance(raw_title, str) and raw_title.strip() else None
            bound_cwd = self._cwds.get(acp_id)
            if filter_key is not None:
                if bound_cwd is None or _cwd_key(bound_cwd) != filter_key:
                    continue
                entry_cwd = bound_cwd
            else:
                entry_cwd = bound_cwd if bound_cwd is not None else fallback_cwd
            entry = {
                "sessionId": acp_id,
                "cwd": entry_cwd,
            }
            if title is not None:
                self.titles[acp_id] = title
                entry["title"] = title
            else:
                self.titles.pop(acp_id, None)
            updated = _iso_ms(r.get("updated_at_ms"))
            if updated is not None:
                entry["updatedAt"] = updated
            out.append(entry)
        return {"sessions": out}

    def h_session_new(self, params, rpc_id):
        # Allocate a local placeholder ID; defer session.start until the first
        # session/prompt so clients that probe session/new for the model catalog
        # never leave empty side chats on the Muse VM.
        cwd = _opt_abs_cwd(params)
        sid = f"acp-{uuid.uuid4().hex}"
        self.sessions[sid] = _SessionState(sid, None, lazy=True)
        if cwd is not None:
            self._set_cwd(sid, cwd)
        self._last_session_id = sid
        self._sync_idle_drop()
        return {"sessionId": sid, "configOptions": STATIC_MODEL_OPTION}

    def _update(self, acp_id, update):
        self.notify("session/update", {"sessionId": acp_id, "update": update})

    def _emit_chunk(self, acp_id, kind, message_id, text):
        if not text:
            return
        self._update(acp_id, {
            "sessionUpdate": kind,
            "messageId": message_id,
            "content": {"type": "text", "text": text},
        })

    def _history_page(self, gw_sid, limit, gw=None, before_seq=None):
        body = {"limit": limit}
        if gw_sid:
            body["session_id"] = gw_sid
        if before_seq is not None:
            body["before_seq"] = before_seq
        d = (gw or self.gw()).call_json("chat.history", body=body)
        raw = d.get("chat_events")
        return (raw if isinstance(raw, list) else []), bool(d.get("has_more"))

    def _fetch_history(self, gw_sid, limit, stop_at=None, warn_id=None, warn_floor=None):
        by_seq = {}
        no_seq = {}
        before_seq = None
        for page_num in range(1, MAX_HISTORY_PAGES + 1):
            page, has_more = self._call_retry(
                lambda gw, _b=before_seq: self._history_page(gw_sid, limit, gw=gw, before_seq=_b)
            )
            if not page:
                if has_more and warn_id is not None:
                    print(f"warning: poll backfill ({warn_id}) stalled on empty page (floor {warn_floor})", file=sys.stderr)
                break
            seqs = _merge_history_page(page, by_seq, no_seq)
            if not has_more:
                break
            if not seqs:
                if warn_id is not None:
                    print(f"warning: poll backfill ({warn_id}) stopped with no seqs (floor {warn_floor})", file=sys.stderr)
                break
            oldest = min(seqs)
            if stop_at is not None and oldest <= stop_at:
                break
            if before_seq is not None and oldest >= before_seq:
                if warn_id is not None:
                    print(f"warning: poll backfill ({warn_id}) stalled at seq {oldest} (floor {warn_floor})", file=sys.stderr)
                break
            if page_num == MAX_HISTORY_PAGES and warn_id is not None:
                print(
                    f"warning: poll backfill ({warn_id}) reached {MAX_HISTORY_PAGES} page limit at seq {oldest} (floor {warn_floor})",
                    file=sys.stderr,
                )
            before_seq = oldest
        return sorted([*by_seq.values(), *no_seq.values()], key=lambda e: bridge._num(e.get("seq")) or 0)

    def _step_load(self, load):
        page, has_more = self._call_retry(
            lambda gw, _b=load.before_seq: self._history_page(load.gw_sid, HISTORY_LIMIT, gw=gw, before_seq=_b)
        )
        load.pages += 1
        seqs = _merge_history_page(page, load.by_seq, load.no_seq)
        if not has_more:
            return True
        oldest = min(seqs) if seqs else None
        if not page or oldest is None or (load.before_seq is not None and oldest >= load.before_seq):
            raise GatewayError(-1, "history pagination stalled with more events remaining")
        if load.pages >= MAX_HISTORY_PAGES:
            raise GatewayError(-1, f"history exceeds safety limit of {MAX_HISTORY_PAGES} pages")
        load.before_seq = oldest
        return False

    def _cancel_load(self, acp_id):
        load = self._loads.pop(acp_id, None)
        if load is None:
            return False
        self._sync_idle_drop()
        if load.rpc_id is not None:
            self.error(load.rpc_id, REQUEST_CANCELLED, "session/load cancelled")
        return True

    def _fail_all_loads(self, exc):
        if not self._loads:
            return False
        loads = list(self._loads.values())
        self._loads.clear()
        self._sync_idle_drop()
        for load in loads:
            if load.rpc_id is not None:
                self._error_response(load.rpc_id, exc, schedule_reconnect=False)
        return True

    def _schedule_load_retry(self, load, exc):
        if self._gw is None or not isinstance(exc, GatewayError) or exc.status not in _RETRYABLE_GATEWAY_STATUS:
            return False
        if load.retries >= len(_LOAD_RETRY_DELAYS):
            return False
        delay = _LOAD_RETRY_DELAYS[load.retries]
        load.retries += 1
        load.retry_at = self.clock() + delay
        self._loads[load.acp_id] = load
        self._sync_idle_drop()
        print(
            f"session/load retry ({load.acp_id}, {load.retries}/{len(_LOAD_RETRY_DELAYS)}, in {delay:g}s): {error_text(exc)}",
            file=sys.stderr,
        )
        return True

    def _advance_load(self, acp_id):
        load = self._loads.get(acp_id)
        if load is None:
            return
        if load.retry_at is not None and self.clock() < load.retry_at:
            return
        load.retry_at = None
        try:
            done = self._step_load(load)
            load.retries = 0
            if not done:
                return
            self._loads.pop(acp_id, None)
            result = self._finalize_load(load)
        except AuthError as e:
            self._handle_auth_error(e, self.sessions.get(acp_id))
            return
        except Exception as e:
            if self._schedule_load_retry(load, e):
                return
            self._loads.pop(acp_id, None)
            if isinstance(e, GatewayError) and load.gw_sid and chat.is_not_found(e) and acp_id in self._aliases:
                self._drop_alias(acp_id)
            if load.rpc_id is not None:
                self._error_response(load.rpc_id, e)
            if self._gw is None and not self.sessions:
                self._fail_all_loads(e)
            self._sync_idle_drop()
            return
        self._sync_idle_drop()
        if load.rpc_id is not None:
            self.reply(load.rpc_id, result)

    def _msg_id(self, m):
        return m.get("id") or f"{m['role']}-{m.get('seq') or 0}"

    def _chunk_kind(self, m):
        if m["role"] == "user":
            return "user_message_chunk"
        # Public commentary matches live delta chunks and Muse UI; turn-settle and pending tracking still distinguish it.
        return "agent_message_chunk"

    def _finish_turn(self, st, stop_reason=None, exc=None, schedule_reconnect=True):
        if st is None or st.turn is None:
            return False
        turn, st.turn = st.turn, None
        st.next_poll = self.clock() + self.idle_poll
        if exc is not None:
            self._error_response(turn.rpc_id, exc, schedule_reconnect=schedule_reconnect)
        else:
            self.reply(turn.rpc_id, {"stopReason": stop_reason})
        if self._stream is not None and self.sessions and not isinstance(exc, AuthError):
            self._request_stream_sync(immediate=False)
        return True

    def _fail_all_turns(self, exc, schedule_reconnect=True):
        failed = False
        for other in list(self.sessions.values()):
            if self._finish_turn(other, exc=exc, schedule_reconnect=schedule_reconnect):
                failed = True
        return failed

    def _handle_auth_error(self, exc, st=None):
        self.drop_gw()
        self._clear_reconnect()
        if self._stream is not None:
            self._stream.mark_auth_failed()
            self._stream.stop()
        if self._activity is not None:
            self._activity.mark_auth_failed()
            self._activity.stop()
        st_had_turn = st is not None and st.turn is not None
        idle_st = next((s for s in self.sessions.values() if s.turn is None), None)
        self._fail_all_turns(exc, schedule_reconnect=False)
        had_load = self._fail_all_loads(exc)
        if st is not None:
            if not st_had_turn and not had_load:
                self._emit_auth_error(st, exc)
        elif idle_st is not None and not had_load:
            self._emit_auth_error(idle_st, exc)
        elif not self.sessions and not had_load:
            self._emit_auth_error(None, exc)

    def _chat_stream_body(self, gw_sid, text):
        body = {
            "items": [{"type": "text", "text": text}],
            "node_id": self.config()["node_id"],
            "capabilities": {},
        }
        if gw_sid:
            body["session_id"] = gw_sid
        return body

    def _oneof_elicitation_params(self, acp_id, message, field_key, title, one_of):
        return {
            "sessionId": acp_id,
            "mode": "form",
            "message": message,
            "requestedSchema": {
                "type": "object",
                "properties": {
                    field_key: {
                        "type": "string",
                        "title": title,
                        "oneOf": one_of,
                    }
                },
                "required": [field_key],
            },
        }

    def _bump_turn_deadline(self, st, seq, m, ev, now, final):
        if st.turn is None or seq <= st.turn.baseline:
            return
        if m.get("commentary"):
            if seq <= st.turn.last_reply_seq:
                return
            if final:
                st.turn.set_deadline(now + self.wait)
            else:
                st.turn.extend_deadline(now + self.wait)
        elif not final or cli.is_reply(ev, st.turn.baseline):
            if final:
                st.turn.last_reply_seq = max(st.turn.last_reply_seq, seq)
                st.turn.set_deadline(now + self.settle)
                self._maybe_fast_settle(st)
            else:
                st.turn.extend_deadline(now + self.settle)

    def _forget_session(self, acp_id, stop_reason=None, exc=None, is_lazy=False, gw_sid=None):
        self._cancel_load(acp_id)
        if not is_lazy:
            self._drop_alias(acp_id)
            self._prune_agent_sessions(acp_id)
            self._finish_turn(self.sessions.pop(acp_id, None), stop_reason=stop_reason, exc=exc)
            match_sids = {acp_id, gw_sid} if gw_sid else {acp_id}
            for aid, row in list(self._approval_rows.items()):
                if row.get("session_id") in match_sids:
                    self._approval_rows.pop(aid, None)
                    self._resolved_approvals.pop(aid, None)
                    self._clear_approval_req(aid)
            self._clear_session_requests(acp_id)
            self._prompted_choices = {k for k in self._prompted_choices if k[0] != acp_id}
        else:
            self.sessions.pop(acp_id, None)
        self.titles.pop(acp_id, None)
        self._drop_cwd(acp_id)
        if self._last_session_id == acp_id:
            self._last_session_id = None
        self._sync_idle_drop()
        if not is_lazy and (self._stream is not None or self._activity is not None):
            if self._desired_stream_session() is None:
                self._stop_stream()
            else:
                self._request_stream_sync(immediate=False)

    def _clear_session_requests(self, acp_id):
        for aid, pending in list(self._pending_approvals.items()):
            if pending["target"] == acp_id:
                self._clear_approval_req(aid)
        for req_id, entry in list(self._pending_client_reqs.items()):
            if entry.get("session_id") == acp_id:
                self._pending_client_reqs.pop(req_id, None)

    def _finalize_load(self, load):
        acp_id = load.acp_id
        gw_sid = load.gw_sid
        events = load.sorted_events()
        old = self.sessions.get(acp_id)
        st = _SessionState(acp_id, gw_sid)
        st.prime(events)
        if old is not None:
            final_seqs = {ev.get("seq") or 0 for ev in events if not _is_pending_assistant(ev)}
            for seq, seen in old.pending.items():
                if seq not in final_seqs:
                    st.pending.setdefault(seq, seen)
                    if seq in old.draft_texts:
                        st.draft_texts[seq] = old.draft_texts[seq]
                    if seq in old.delta_msg_ids:
                        st.delta_msg_ids[seq] = old.delta_msg_ids[seq]
                    if seq in old.delta_texts:
                        st.delta_texts[seq] = old.delta_texts[seq]
                    if seq in old.delta_seqs:
                        st.delta_seqs[seq] = old.delta_seqs[seq]
                    if seq in old.text_sealed:
                        st.text_sealed.add(seq)
            for seq, seen in old.stream_poll_drafts.items():
                if seq not in final_seqs:
                    st.stream_poll_drafts.setdefault(seq, seen)
            st._cap_pending()
        now = self.clock()
        if old is not None and old.turn is not None:
            # Preserve an active turn and monotonic floor across session/load.
            st.floor = max(st.floor, old.floor)
            st.turn = old.turn
            st.last_activity = old.last_activity
            st.last_subagent_count = old.last_subagent_count
            st.emitted_tools = dict(old.emitted_tools)
            st.active_goal_ids = set(old.active_goal_ids)
            for ev in events:
                seq = ev.get("seq") or 0
                if seq > st.turn.baseline and _display_text_ready(ev) and cli.is_reply(ev, st.turn.baseline):
                    st.turn.last_reply_seq = max(st.turn.last_reply_seq, seq)
                    st.turn.deadline = min(st.turn.deadline, now + self.settle)
            st.next_poll = now + self.send_poll
        else:
            st.next_poll = now + self.idle_poll
        self.sessions[acp_id] = st
        if load.cwd is not None:
            self._set_cwd(acp_id, load.cwd)
        self._last_session_id = acp_id
        if self._tap is not None:
            self._tap.watch_session(gw_sid)
        self._sync_idle_drop()
        self._request_stream_sync(immediate=False)
        title = self.titles.get(acp_id)
        if title:
            self._update(acp_id, {"sessionUpdate": "session_info_update", "title": title})
        for ev in events:
            m = bridge.to_message(ev)
            if m is None or not m["text"] or not _is_final_message(m, ev):
                continue
            self._emit_chunk(acp_id, self._chunk_kind(m), self._msg_id(m), m["text"])
        return {"configOptions": STATIC_MODEL_OPTION}

    def h_session_load(self, params, rpc_id):
        acp_id = _req_str(params, "sessionId")
        cwd = _opt_abs_cwd(params)
        self._cancel_load(acp_id)
        old = self.sessions.get(acp_id)
        if old is not None and old.lazy:
            if cwd is not None:
                self._set_cwd(acp_id, cwd)
            self._last_session_id = acp_id
            return {"configOptions": STATIC_MODEL_OPTION}
        if self._alias_file:
            self._load_aliases(strict=True)
        gw_sid = self._resolve_gw_sid(acp_id)
        load = _PendingLoad(rpc_id, acp_id, gw_sid, cwd=cwd)
        try:
            done = self._step_load(load)
        except GatewayError as e:
            if self._schedule_load_retry(load, e):
                return _DEFERRED
            if gw_sid and chat.is_not_found(e) and acp_id in self._aliases:
                self._drop_alias(acp_id)
            raise
        if done:
            return self._finalize_load(load)
        self._loads[acp_id] = load
        self._sync_idle_drop()
        return _DEFERRED

    def h_session_delete(self, params, rpc_id):
        acp_id = _req_str(params, "sessionId")
        if acp_id == MAIN_SESSION_ID:
            raise BadParams("cannot delete the main chat")
        existing = self.sessions.get(acp_id)
        is_lazy = existing is not None and existing.lazy
        if not is_lazy and self._alias_file:
            self._load_aliases(strict=True)
        gw_sid = None if is_lazy else self._resolve_gw_sid(acp_id)
        if not is_lazy:
            cli.session_op(self.gw(), "delete", gw_sid)
        self._forget_session(acp_id, stop_reason="cancelled", is_lazy=is_lazy, gw_sid=gw_sid)
        return {}

    def _baseline(self, gw_sid, known_max):
        evs, _ = self._call_retry(lambda gw: self._history_page(gw_sid, 1, gw=gw))
        return max([e.get("seq") or 0 for e in evs] or [known_max])

    def _resolve_prompt_text(self, blocks):
        parts = []
        for block in blocks:
            if not isinstance(block, dict):
                raise BadParams("each prompt entry must be a content block object")
            btype = block.get("type")
            if btype == "text":
                t = block.get("text")
                if isinstance(t, str) and t:
                    parts.append(t)
            elif btype == "resource_link":
                parts.append(_resolve_resource_link(block.get("uri")))
            else:
                raise BadParams(f"unsupported content block type {btype!r} in v1")
        return "\n\n".join(parts)

    def h_session_prompt(self, params, rpc_id):
        if rpc_id is None:
            print("ignoring session/prompt notification without id", file=sys.stderr)
            return _DEFERRED
        acp_id = _req_str(params, "sessionId")
        prompt = params.get("prompt")
        if not isinstance(prompt, list):
            raise BadParams("'prompt' must be a list of content blocks")
        text = self._resolve_prompt_text(prompt)
        if not text.strip():
            raise BadParams("prompt must contain text or a readable resource_link")
        existing = self.sessions.get(acp_id)
        if existing is not None and existing.lazy:
            d = cli.start_session(self.gw(), None)
            real_sid = d.get("session_id") or d.get("id") if isinstance(d, dict) else None
            if not isinstance(real_sid, str) or not real_sid:
                raise GatewayError(-1, "session.start returned no session id")
            # Persist the alias immediately after session.start succeeds so a retry
            # after a transient baseline/chat.stream failure reuses real_sid instead
            # of creating a second orphan side chat on the VM.
            existing.lazy = False
            existing.gw_sid = real_sid
            self._record_alias(acp_id, real_sid)
            if isinstance(d.get("title"), str) and d.get("title"):
                self.titles[acp_id] = d["title"]
            gw_sid = real_sid
            known_max = 0
        else:
            gw_sid = self._resolve_gw_sid(acp_id)
            known_max = existing.max_seq() if existing is not None else 0
        baseline = self._baseline(gw_sid, known_max)
        body = self._chat_stream_body(gw_sid, text)
        self.gw()._open("chat.stream", body=body)
        # Mutate session state only after chat.stream succeeds so errors leave
        # any existing turn and floor untouched.
        st = self._ensure_session(acp_id)
        # A form can outlive end_turn while the user considers a quick reply.
        self._clear_session_requests(acp_id)
        self._finish_turn(st, stop_reason="cancelled")
        st.floor = max(st.floor, baseline)
        st.primed = True
        st.poll_failures = 0
        now = self.clock()
        st.turn = _InFlightTurn(rpc_id, baseline, now + self.wait, hard_deadline=now + self.max_wait)
        st.last_activity = None
        st.last_subagent_count = 0
        st.next_poll = now + self.send_poll
        self._request_stream_sync(immediate=True)
        return _DEFERRED

    def h_session_cancel(self, params, rpc_id):
        acp_id = params.get("sessionId")
        if not isinstance(acp_id, str) or not acp_id:
            return None
        self._cancel_load(acp_id)
        st = self.sessions.get(acp_id)
        self._clear_session_requests(acp_id)
        if st is None or st.lazy:
            return None
        if not self._finish_turn(st, stop_reason="cancelled"):
            return None
        if self._gw is not None:
            try:
                body = {"session_id": st.gw_sid} if st.gw_sid else {}
                self._gw.call_json("chat.cancel", body=body)
            except Exception:
                # Best-effort only: chat.cancel payload varies across VMs and
                # must never block or undo local cancellation.
                pass
        return None

    def _apply_events(self, st, events, now):
        for ev in sorted(events, key=lambda e: bridge._num(e.get("seq")) or 0):
            ev_seq = bridge._num(ev.get("seq")) or 0
            if ev_seq > 0:
                st.scanned = max(st.scanned, ev_seq)
            m = bridge.to_message(ev)
            if m is None:
                if (ev_seq in st.pending or ev_seq in st.stream_poll_drafts) and not _is_pending_assistant(ev):
                    st._drop_pending(ev_seq)
                    st.floor = max(st.floor, ev_seq)
                continue
            seq = m["seq"] or 0
            fresh = seq > st.floor or seq in st.pending or seq in st.stream_poll_drafts
            if not fresh:
                continue
            if _is_final_message(m, ev):
                st.floor = max(st.floor, seq)
                prev = st.draft_texts.get(seq, "")
                sealed = seq in st.text_sealed
                mid = st.delta_msg_ids.get(seq) or self._msg_id(m)
                st._drop_pending(seq)
                if m["role"] == "assistant" and m["text"]:
                    norm_prev = _strip_placeholders(prev, m)
                    out_text = _delta_tail(norm_prev, m["text"])
                    if out_text and (not sealed or out_text.strip()):
                        out_text = _separate_rewrite(prev, m["text"], out_text)
                        self._emit_chunk(st.acp_id, self._chunk_kind(m), mid, out_text)
                if m["role"] == "assistant" and m.get("choices"):
                    self._prompt_choices(st, seq, m)
                self._bump_turn_deadline(st, seq, m, ev, now, final=True)
            elif m["role"] == "assistant":
                # Buffer mutable poll drafts and display_text_ready=False text until
                # final because ACP agent_message_chunk updates are append-only.
                if seq in st.text_sealed:
                    continue
                cur = m["text"]
                if not m.get("commentary") and self._stream_active_for(st.acp_id):
                    if seq not in st.stream_poll_drafts or cur != st.stream_poll_drafts[seq]:
                        st.stream_poll_drafts[seq] = cur
                        while len(st.stream_poll_drafts) > MAX_PENDING:
                            st.stream_poll_drafts.pop(min(st.stream_poll_drafts), None)
                        self._bump_turn_deadline(st, seq, m, ev, now, final=False)
                    continue
                st.stream_poll_drafts.pop(seq, None)
                if seq not in st.pending or cur != st.pending[seq]:
                    st.pending[seq] = cur
                    self._bump_turn_deadline(st, seq, m, ev, now, final=False)
                st._cap_pending()

    def _prompt_choices(self, st, seq, m):
        if not self.supports_elicitation_form:
            return
        acp_id = st.acp_id
        for idx, c in enumerate(m.get("choices") or []):
            opts = list(dict.fromkeys(o for o in (c.get("options") or []) if isinstance(o, str)))
            if not opts or c.get("selected"):
                continue
            wid = c.get("id")
            key = (acp_id, wid if isinstance(wid, str) and wid else f"seq-{seq}-{idx}")
            if key in self._prompted_choices:
                continue
            self._prompted_choices.add(key)
            allowed = set(opts)

            def on_response(result, error, _acp_id=acp_id, _allowed=allowed):
                if error or not isinstance(result, dict) or result.get("action") != "accept":
                    return
                content = result.get("content")
                picked = content.get("choice") if isinstance(content, dict) else None
                if not isinstance(picked, str) or picked not in _allowed:
                    return
                cur = self.sessions.get(_acp_id)
                if cur is None:
                    return
                body = self._chat_stream_body(cur.gw_sid, picked)
                try:
                    self.gw()._open("chat.stream", body=body)
                except AuthError as e:
                    self._handle_auth_error(e, cur)
                except Exception as e:
                    print(f"choice reply error ({_acp_id}): {type(e).__name__}: {error_text(e)}", file=sys.stderr)
                else:
                    cur.next_poll = self.clock() + self.send_poll

            prompt_text = m["text"].strip() if m.get("text") else ""
            if not prompt_text or len(prompt_text) > 200:
                prompt_text = "Choose an option"
            self._send_client_request(
                "elicitation/create",
                self._oneof_elicitation_params(
                    acp_id,
                    prompt_text,
                    "choice",
                    "Options",
                    [{"const": o, "title": o} for o in opts],
                ),
                on_response,
                session_id=acp_id,
            )

    def _emit_auth_error(self, st, exc):
        self._auth_err_seq += 1
        msg = f"auth error: {exc} (run `muse-cli auth export`)"
        print(msg, file=sys.stderr)
        if st is not None:
            self._emit_chunk(st.acp_id, "agent_message_chunk", f"auth-error-{self._auth_err_seq}", msg)

    def _reconnect(self):
        try:
            self.gw()
        except AuthError as e:
            self.drop_gw()
            self._clear_reconnect()
            first = next(iter(self.sessions.values()), None)
            had_turn = any(s.turn is not None for s in self.sessions.values())
            self._fail_all_turns(e, schedule_reconnect=False)
            had_load = self._fail_all_loads(e)
            if not had_turn and not had_load:
                self._emit_auth_error(first, e)
        except Exception as e:
            self.drop_gw()
            self._schedule_reconnect()
            print(f"reconnect error (retry in {self.backoff}s): {error_text(e)}", file=sys.stderr)

    def _record_poll_failure(self, st, exc, label):
        st.poll_failures += 1
        print(f"poll error ({st.acp_id}, {st.poll_failures}/{MAX_POLL_FAILURES}): {label}", file=sys.stderr)
        if self._gw is None or st.poll_failures >= MAX_POLL_FAILURES:
            st.poll_failures = 0
            self.drop_gw()
            self._fail_all_turns(exc, schedule_reconnect=False)
            self._schedule_reconnect()

    def _fetch_poll_events(self, st):
        stop_at = max(st.floor, st.scanned) + 1
        return self._fetch_history(
            st.gw_sid, POLL_LIMIT, stop_at=stop_at, warn_id=st.acp_id, warn_floor=st.floor
        )

    def _poll_session(self, st):
        if st.lazy:
            return
        try:
            events = self._fetch_poll_events(st)
        except AuthError as e:
            self._handle_auth_error(e, st)
            return
        except GatewayError as e:
            if st.gw_sid and chat.is_not_found(e):
                self._forget_session(st.acp_id, exc=e, gw_sid=st.gw_sid)
                return
            self._record_poll_failure(st, e, str(e))
            return
        except Exception as e:
            self._record_poll_failure(st, e, f"{type(e).__name__}: {error_text(e)}")
            return
        else:
            st.poll_failures = 0
            self._apply_events(st, events, self.clock())
        finally:
            if st.acp_id in self.sessions:
                st.next_poll = self.clock() + (self.send_poll if st.turn else self.idle_poll)

    def _route_approval_session(self, row):
        sid = row.get("session_id")
        if isinstance(sid, str):
            mapped = self._aliases_rev.get(sid, sid)
            if mapped in self.sessions and not self.sessions[mapped].lazy:
                return mapped
        if (self._last_session_id in self.sessions
                and not self.sessions[self._last_session_id].lazy
                and self.sessions[self._last_session_id].turn is not None):
            return self._last_session_id
        for acp_id, st in self.sessions.items():
            if not st.lazy and st.turn is not None:
                return acp_id
        if self._last_session_id in self.sessions and not self.sessions[self._last_session_id].lazy:
            return self._last_session_id
        if MAIN_SESSION_ID in self.sessions:
            return MAIN_SESSION_ID
        for acp_id, st in self.sessions.items():
            if not st.lazy:
                return acp_id
        return None

    def _has_pending_approval(self, acp_id):
        for aid, pending in self._pending_approvals.items():
            if pending["target"] == acp_id and aid in self._approval_rows:
                return True
        return False

    def _refresh_turn_wait(self, acp_id):
        st = self.sessions.get(acp_id)
        if st is not None and st.turn is not None and st.turn.last_reply_seq == 0:
            st.turn.extend_deadline(self.clock() + self.wait)

    def _clear_approval_req(self, aid):
        pending = self._pending_approvals.pop(aid, None)
        if pending is None:
            return None
        self._pending_client_reqs.pop(pending["req_id"], None)
        return pending["target"]

    def _expire_approvals(self):
        now_ms = int(time.time() * 1000)
        for aid, row in list(self._approval_rows.items()):
            if bridge.approval_expired(row.get("expires_at_ms"), now_ms):
                self._approval_rows.pop(aid, None)
                self._resolved_approvals.pop(aid, None)
                target = self._clear_approval_req(aid)
                if target:
                    self._refresh_turn_wait(target)

    def _update_approvals(self, rows):
        incoming = {r["id"]: r for r in rows}
        for aid in list(self._pending_approvals):
            row = incoming.get(aid)
            if row is None or self._pending_approvals[aid]["row"] != row:
                target = self._clear_approval_req(aid)
                if target:
                    self._refresh_turn_wait(target)
        for aid in list(self._resolved_approvals):
            row = incoming.get(aid)
            if row is None or self._resolved_approvals[aid] != row:
                self._resolved_approvals.pop(aid, None)
        self._approval_rows = incoming
        for row in rows:
            aid = row["id"]
            if not row["options"] or aid in self._pending_approvals or self._resolved_approvals.get(aid) == row:
                continue
            target = self._route_approval_session(row)
            if target is not None:
                self._prompt_approval(target, row)

    def _prompt_approval(self, acp_id, row):
        aid = row["id"]
        opts = row["options"]
        kinds = [_perm_kind(o["kind"]) for o in opts]
        has_scope = any(o.get("scope") for o in opts)
        dup_kinds = len(set(kinds)) != len(kinds)
        use_form = self.supports_elicitation_form and (len(opts) > 2 or has_scope or dup_kinds)
        option_map = {}
        one_of = []
        perm_options = []
        for opt, pkind in zip(opts, kinds):
            scope = opt.get("scope")
            opt_key = f"{opt['kind']}:{scope}" if scope else opt["kind"]
            option_map[opt_key] = opt
            choice = {"const": opt_key, "title": opt["label"]}
            if scope:
                choice["description"] = f"Scope: {scope}"
            one_of.append(choice)
            perm_options.append({"optionId": opt_key, "name": opt["label"], "kind": pkind})

        message = _approval_message(row, include_details=use_form)

        def on_response(result, error):
            target = self._clear_approval_req(aid)
            if target:
                self._refresh_turn_wait(target)
            if error or not isinstance(result, dict):
                self._resolved_approvals[aid] = row
                return
            if use_form:
                if result.get("action") != "accept":
                    self._resolved_approvals[aid] = row
                    return
                content = result.get("content")
                selected_key = content.get("decision") if isinstance(content, dict) else None
            else:
                outcome = result.get("outcome")
                if not isinstance(outcome, dict) or outcome.get("outcome") != "selected":
                    self._resolved_approvals[aid] = row
                    return
                selected_key = outcome.get("optionId")
            opt = option_map.get(selected_key) if isinstance(selected_key, str) else None
            if opt is None:
                self._resolved_approvals[aid] = row
                return
            if self._decide_approval(aid, row, opt, target or acp_id):
                self._resolved_approvals[aid] = row
            else:
                self._resolved_approvals.pop(aid, None)

        if use_form:
            req_id = self._send_client_request(
                "elicitation/create",
                self._oneof_elicitation_params(
                    acp_id,
                    message,
                    "decision",
                    row.get("action") or "Decision",
                    one_of,
                ),
                on_response,
                session_id=acp_id,
            )
        else:
            raw_input = {"action": row.get("action") or row["title"]}
            if row.get("summary"):
                raw_input["summary"] = row["summary"]
            if row.get("details"):
                raw_input["details"] = row["details"]
            req_id = self._send_client_request(
                "session/request_permission",
                {
                    "sessionId": acp_id,
                    "toolCall": {
                        "toolCallId": f"approval-{aid}",
                        "title": message,
                        "kind": "execute",
                        "rawInput": raw_input,
                    },
                    "options": perm_options,
                },
                on_response,
                session_id=acp_id,
            )
        self._pending_approvals[aid] = {"req_id": req_id, "row": row, "target": acp_id}

    def _decide_approval(self, aid, expected_row, opt, acp_id):
        self._expire_approvals()
        cur = self._approval_rows.get(aid)
        if cur is None or cur != expected_row:
            return True
        decision = opt["kind"]
        scope = opt.get("scope")
        body = bridge.approval_decide_body(aid, decision, cur.get("revision"), scope)
        try:
            self._call_retry(lambda gw: gw.call_json("egress.approval.decide", path_params={"approval_id": aid}, body=body))
            return True
        except AuthError as e:
            self._handle_auth_error(e, self.sessions.get(acp_id))
            return False
        except Exception as e:
            print(f"approval decide error ({aid}): {type(e).__name__}: {error_text(e)}", file=sys.stderr)
            self._ensure_reconnect()
            return False

    def _approval_interval(self):
        if self._stream is not None and self._stream.connected:
            return max(self.approval_poll * 6, 30.0)
        return self.approval_poll

    def _poll_approvals(self):
        self._next_approvals = self.clock() + self._approval_interval()
        try:
            d = self.gw().call_json("egress.approvals", body={}, timeout=5)
        except AuthError as e:
            self._handle_auth_error(e)
            return
        except Exception:
            # Sentinel may be absent for an account; keep chat online and retry.
            self._approval_failures += 1
            self._next_approvals = self.clock() + min(
                BACKOFF_MAX, self.approval_poll * 2 ** min(self._approval_failures, 4)
            )
            return
        self._approval_failures = 0
        self._update_approvals(bridge.normalize_approvals(
            d, int(time.time() * 1000), loaded_threads=self.sessions))

    def next_wake(self):
        now = self.clock()
        times = [now + 1.0]
        if self.reconnect_at is not None:
            times.append(self.reconnect_at)
        elif self._gw is not None:
            for load in self._loads.values():
                times.append(now if load.retry_at is None else load.retry_at)
            if self._idle_drop_at is not None:
                times.append(self._idle_drop_at)
            if self.sessions:
                times.append(self._next_approvals)
            for st in self.sessions.values():
                if st.lazy:
                    continue
                times.append(st.next_poll)
        for st in self.sessions.values():
            if st.turn is not None:
                times.append(st.turn.deadline)
        if self._stream is not None and self._stream_switch_at is not None:
            times.append(self._stream_switch_at)
        return min(times)

    def _expire_turns(self, now):
        for st in list(self.sessions.values()):
            if st.turn is not None and now >= st.turn.deadline:
                if st.turn.last_reply_seq == 0:
                    if self._has_pending_approval(st.acp_id):
                        st.turn.deadline = now + self.wait
                    else:
                        self._finish_turn(
                            st,
                            exc=TimeoutError(f"timed out after {self.wait:g}s waiting for reply"),
                            schedule_reconnect=False,
                        )
                else:
                    self._finish_turn(st, stop_reason="end_turn")

    def tick(self):
        self._drain_stream()
        self._expire_approvals()
        now = self.clock()
        if self._stream is not None and self._stream_switch_at is not None and now >= self._stream_switch_at:
            self._stream_switch_at = None
            target = self._desired_stream_session()
            if target is not None:
                self._stream.watch(target, self._resolve_gw_sid(target))
        if self.reconnect_at is not None:
            if not self.sessions and not self._loads:
                self._sync_idle_drop()
                return
            if now >= self.reconnect_at:
                self._reconnect()
                now = self.clock()
        if self._gw is not None:
            if not self.sessions and not self._loads:
                if self._idle_drop_at is not None and now >= self._idle_drop_at:
                    self.drop_gw()
                return
            self._idle_drop_at = None
            for acp_id in list(self._loads):
                if acp_id not in self._loads:
                    continue
                self._advance_load(acp_id)
                if self._gw is None or self.reconnect_at is not None:
                    break
            now = self.clock()
            if self._gw is None:
                self._expire_turns(now)
                self._expire_approvals()
                return
            if self.sessions and now >= self._next_approvals:
                self._poll_approvals()
                now = self.clock()
            for st in list(self.sessions.values()):
                if self._gw is None:
                    break
                if st.acp_id not in self.sessions or st.lazy:
                    continue
                if now >= st.next_poll:
                    self._poll_session(st)
                    now = self.clock()
        self._expire_turns(self.clock())
        self._expire_approvals()


_DEFERRED = object()


def serve(server, fd):
    """Read NDJSON JSON-RPC messages from fd until EOF."""
    q = queue.Queue()

    def reader():
        # os.read avoids daemon-thread exit deadlocks on buffered sys.stdin.
        buf = b""
        try:
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    if line.strip():
                        q.put(line.decode("utf-8", "replace"))
            if buf.strip():
                q.put(buf.decode("utf-8", "replace"))
        except OSError:
            pass
        finally:
            q.put(None)

    threading.Thread(target=reader, daemon=True).start()
    server._set_wake(lambda: q.put(""))
    try:
        while True:
            wake_in = server.next_wake() - server.clock()
            timeout = 0.0 if wake_in <= 0 else min(1.0, max(0.01, wake_in))
            try:
                raw = q.get(timeout=timeout)
            except queue.Empty:
                raw = ""
            if raw is None:
                break
            if raw:
                server.handle_line(raw)
            server.tick()
    finally:
        server.close()


def make_server(send, demo=False, clock=time.monotonic, settle=None):
    if demo:
        from .demo import DemoGateway, World
        try:
            speed = float(os.environ.get("MUSE_CLI_DEMO_SPEED") or 1)
        except ValueError:
            speed = 1.0
        speed = speed if math.isfinite(speed) and speed > 0 else 1.0
        speed = max(0.1, speed)
        world = World(clock, speed)
        srv = Server(
            send,
            clock=clock,
            connect=lambda cfg: DemoGateway(world),
            cfg={"node_id": "demo-node", "cookies_file": ""},
            settle=settle,
        )
        srv.send_poll = 0.08 / speed
        srv.idle_poll = 2.0 / speed
        return srv
    return Server(
        send,
        clock=clock,
        settle=settle,
        cwd_file=os.path.join(cli.CONFIG_DIR, "acp-cwds.json"),
        stream_connect=cli.connect,
        activity_connect=cli.connect,
        alias_file=os.path.join(cli.CONFIG_DIR, "acp-sessions.json"),
    )


def main_cmd(args):
    demo = getattr(args, "demo", False) or os.environ.get("MUSE_CLI_DEMO") == "1"
    writer = bridge.Writer(bridge.isolate_stdout())
    server = make_server(writer.send, demo=demo)
    if not demo:
        from . import event_tap
        server._tap = event_tap.from_env(server.config)
    try:
        serve(server, bridge.isolate_stdin())
    finally:
        try:
            writer.fh.close()
        except OSError:
            pass
