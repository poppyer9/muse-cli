"""Read-only FUSE3 mount for the personal muse.ai VM filesystem (optional `mount` extra)."""
import base64
import datetime
import errno
import os
import posixpath
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time

from curl_cffi import CurlError

from .gateway import AuthError, GatewayError, error_text

try:
    import mfusepy
    from mfusepy import FUSE, FuseOSError, Operations
except ImportError:
    mfusepy = None
    FUSE = None
    Operations = object

    class FuseOSError(OSError):
        def __init__(self, err):
            super().__init__(err, os.strerror(err))
            self.errno = err


INSTALL_HINT = (
    "muse-cli mount requires the optional 'mount' extra (mfusepy). "
    "Install it with: pip install 'muse-cli[mount]' "
    "(or: uv pip install 'muse-cli[mount]')"
)
DEFAULT_LOG_FILE = os.path.join(os.path.expanduser("~/.config/muse-cli"), "mount.log")
_TRANSIENT_ERRORS = (GatewayError, OSError, TimeoutError, CurlError)


def require_mfusepy():
    if FUSE is None:
        raise RuntimeError(INSTALL_HINT)
    return FUSE


def _rel_path(path):
    norm = posixpath.normpath("/" + (path or "").lstrip("/"))
    return "" if norm == "/" else norm.lstrip("/")


def _unwrap(res):
    if isinstance(res, dict) and "result" in res:
        return res["result"]
    return res


def _is_not_found(err):
    if not isinstance(err, GatewayError):
        return False
    if err.status == 404:
        return True
    text = str(err.payload).lower()
    return any(tok in text for tok in ("not found", "not_found", "enoent", "no such file"))


def _parse_mtime_ns(entry):
    ms = entry.get("modified_ms")
    if isinstance(ms, (int, float)):
        return int(ms) * 1_000_000
    raw = entry.get("modifiedAt")
    if isinstance(raw, str) and raw:
        try:
            iso = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
            dt = datetime.datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            return int(round(dt.timestamp() * 1000)) * 1_000_000
        except ValueError:
            pass
    return 0


def _stat_dict(entry, is_dir=None, uid=None, gid=None):
    kind = entry.get("kind") or entry.get("type")
    if kind is None:
        is_directory = bool(is_dir)
    else:
        is_directory = kind in ("directory", "dir")
    mtime_ns = _parse_mtime_ns(entry)
    return {
        "st_mode": (stat.S_IFDIR | 0o555) if is_directory else (stat.S_IFREG | 0o444),
        "st_nlink": 2 if is_directory else 1,
        "st_size": 0 if is_directory else int(entry.get("size") or 0),
        "st_atime": mtime_ns,
        "st_mtime": mtime_ns,
        "st_ctime": mtime_ns,
        "st_uid": uid,
        "st_gid": gid,
    }


class MuseFS(Operations):
    use_ns = True

    def __init__(self, gw_factory=None, gw=None, cache_ttl=5.0, negative_ttl=2.0,
                 clock=time.monotonic, uid=None, gid=None, log_file=None):
        self._gw_factory = gw_factory
        self._gw = gw
        self._cache_ttl = float(cache_ttl)
        self._negative_ttl = float(negative_ttl)
        self._clock = clock
        self._uid = os.getuid() if uid is None else uid
        self._gid = os.getgid() if gid is None else gid
        self._log_file = os.path.abspath(log_file) if log_file else None
        self._lock = threading.Lock()
        self._stat_cache = {}
        self._dir_cache = {}

    def _log(self, message):
        if not self._log_file:
            print(f"muse-cli mount: {message}", file=sys.stderr)
            return
        stamp = time.strftime("%Y-%m-%d %H:%M:%S")
        line = f"{stamp} muse-cli mount: {message}\n".encode("utf-8", "replace")
        try:
            parent = os.path.dirname(self._log_file)
            if parent:
                os.makedirs(parent, exist_ok=True)
            fd = os.open(self._log_file, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.fchmod(fd, 0o600)
            except (AttributeError, OSError):
                pass
            with os.fdopen(fd, "ab") as fh:
                fh.write(line)
        except OSError:
            pass

    def _close_gw_locked(self):
        gw = self._gw
        self._gw = None
        if gw is not None:
            try:
                gw.close()
            except Exception:  # noqa: BLE001
                pass

    def close(self):
        with self._lock:
            self._close_gw_locked()

    def _handle_auth_error(self, err):
        self._log(f"auth error ({err}); run `muse-cli auth export`")
        raise FuseOSError(errno.EACCES) from None

    def _ensure_gw_locked(self):
        if self._gw is not None:
            return self._gw
        if self._gw_factory is None:
            raise FuseOSError(errno.EIO)
        try:
            self._gw = self._gw_factory()
        except AuthError as e:
            self._handle_auth_error(e)
        except _TRANSIENT_ERRORS as e:
            self._log(f"reconnect failed ({error_text(e)})")
            raise FuseOSError(errno.EIO) from None
        return self._gw

    def _call_locked(self, method, body):
        for attempt in range(2):
            gw = self._ensure_gw_locked()
            try:
                return _unwrap(gw.call_json(method, body=body))
            except AuthError as e:
                self._close_gw_locked()
                self._handle_auth_error(e)
            except GatewayError as e:
                if _is_not_found(e):
                    raise
                if e.status == 401:
                    self._close_gw_locked()
                    self._handle_auth_error(e)
                if e.status == 403:
                    raise FuseOSError(errno.EACCES) from None
                if attempt == 1 or self._gw_factory is None:
                    raise FuseOSError(errno.EIO) from None
            except _TRANSIENT_ERRORS:
                if attempt == 1 or self._gw_factory is None:
                    raise FuseOSError(errno.EIO) from None
            # Reconnect once on transient disconnects or a sleeping VM.
            self._close_gw_locked()

    def getattr(self, path, fh=None):
        rel = _rel_path(path)
        if not rel:
            return _stat_dict({}, is_dir=True, uid=self._uid, gid=self._gid)
        with self._lock:
            now = self._clock()
            cached = self._stat_cache.get(rel)
            if cached is not None and cached[0] > now:
                if cached[1] is None:
                    raise FuseOSError(errno.ENOENT)
                return dict(cached[1])
            try:
                data = self._call_locked("fs.stat", {"path": rel})
            except GatewayError:
                self._stat_cache[rel] = (self._clock() + self._negative_ttl, None)
                raise FuseOSError(errno.ENOENT) from None
            attrs = _stat_dict(data, uid=self._uid, gid=self._gid)
            self._stat_cache[rel] = (self._clock() + self._cache_ttl, attrs)
            return dict(attrs)

    def readdir(self, path, fh):
        rel = _rel_path(path)
        with self._lock:
            now = self._clock()
            cached = self._dir_cache.get(rel)
            if cached is not None and cached[0] > now:
                return [".", "..", *cached[1]]
            try:
                data = self._call_locked("fs.list", {"path": rel})
            except GatewayError:
                raise FuseOSError(errno.ENOENT) from None
            expires = self._clock() + self._cache_ttl
            names = []
            for entry in (data.get("entries") if isinstance(data, dict) else None) or []:
                if not isinstance(entry, dict):
                    continue
                name = entry.get("name")
                if not isinstance(name, str) or not name:
                    continue
                names.append(name)
                child = f"{rel}/{name}" if rel else name
                self._stat_cache[child] = (expires, _stat_dict(entry, uid=self._uid, gid=self._gid))
            self._dir_cache[rel] = (expires, names)
            return [".", "..", *names]

    def read(self, path, size, offset, fh):
        if offset < 0:
            raise FuseOSError(errno.EINVAL)
        if size <= 0:
            return b""
        rel = _rel_path(path)
        if not rel:
            raise FuseOSError(errno.EISDIR)
        chunks = []
        total = 0
        cur_offset = offset
        with self._lock:
            while total < size:
                remaining = size - total
                try:
                    data = self._call_locked("fs.read", {"path": rel, "offset": cur_offset, "len": remaining})
                except GatewayError:
                    raise FuseOSError(errno.ENOENT) from None
                b64 = data.get("data_base64") if isinstance(data, dict) else None
                chunk = base64.b64decode(b64) if b64 else b""
                if not chunk:
                    break
                piece = chunk[:remaining]
                chunks.append(piece)
                total += len(piece)
                cur_offset += len(piece)
                if data.get("eof"):
                    break
        return b"".join(chunks)

    def invalidate(self, path=None):
        with self._lock:
            if path is None:
                self._stat_cache.clear()
                self._dir_cache.clear()
                return
            rel = _rel_path(path)
            self._stat_cache.pop(rel, None)
            self._dir_cache.pop(rel, None)
            if rel:
                parent = posixpath.dirname(rel)
                self._dir_cache.pop("" if parent == "." else parent, None)

    def open(self, path, flags):
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            raise FuseOSError(errno.EROFS)
        self.getattr(path)
        return 0

    def access(self, path, amode):
        if amode & os.W_OK:
            raise FuseOSError(errno.EROFS)
        self.getattr(path)
        return 0

    def statfs(self, path):
        return {
            "f_bsize": 4096,
            "f_frsize": 4096,
            "f_namemax": 255,
            "f_flag": getattr(os, "ST_RDONLY", 0),
        }

    def _ro(self, *args, **kwargs):
        raise FuseOSError(errno.EROFS)

    write = _ro
    create = _ro
    truncate = _ro
    unlink = _ro
    mkdir = _ro
    rmdir = _ro
    rename = _ro
    chmod = _ro
    chown = _ro
    mknod = _ro
    link = _ro
    symlink = _ro
    utimens = _ro
    setxattr = _ro
    removexattr = _ro
    fallocate = _ro


def _default_demo_files():
    return {
        "AGENTS.md": b"# Demo Muse Agent\nThis is a synthetic read-only Muse VM mount.\n",
        "SOUL.md": b"# SOUL\nCalm, concise, and helpful.\n",
        "MEMORY.md": b"# MEMORY\n- Mounted via muse-cli mount --demo\n",
        "empty.txt": b"",
        "memory/2026-12-30.md": b"# 2026-12-30\nSample daily memory note.\n",
        "workspace/notes.txt": b"0123456789abcdef" * 8,
    }


class DemoGateway:
    """In-memory fake gateway for `muse-cli mount --demo` and offline tests."""

    def __init__(self, files=None, max_read_chunk=None):
        self._files = dict(_default_demo_files() if files is None else files)
        self._max_read_chunk = max_read_chunk
        self._mtime_ms = 1793333156763
        self._mtime_iso = "2026-10-30T04:05:56.763Z"
        self._dirs = {""}
        for path in self._files:
            parent = posixpath.dirname(path)
            while parent and parent != ".":
                self._dirs.add(parent)
                parent = posixpath.dirname(parent)

    def _entry(self, rel, name):
        full = f"{rel}/{name}" if rel else name
        if full in self._dirs:
            return {
                "name": name,
                "type": "directory",
                "modifiedAt": self._mtime_iso,
                "read_only": False,
            }
        return {
            "name": name,
            "type": "file",
            "size": len(self._files[full]),
            "modifiedAt": self._mtime_iso,
            "read_only": False,
        }

    def _stat_one(self, rel):
        if rel in self._dirs:
            return {
                "path": "/" + rel if rel else "/",
                "kind": "directory",
                "size": 0,
                "modified_ms": self._mtime_ms,
                "read_only": False,
            }
        if rel in self._files:
            return {
                "path": "/" + rel,
                "kind": "file",
                "size": len(self._files[rel]),
                "modified_ms": self._mtime_ms,
                "read_only": False,
            }
        raise GatewayError(404, f"not found: {rel}")

    def call_json(self, method, path_params=None, body=None, query=None, timeout=None):
        body = body or {}
        if method == "fs.list":
            rel = _rel_path(body.get("path", ""))
            if rel not in self._dirs:
                raise GatewayError(404, f"not found: {rel}")
            prefix = f"{rel}/" if rel else ""
            names = set()
            for candidate in (*self._dirs, *self._files):
                if not candidate or candidate == rel or not candidate.startswith(prefix):
                    continue
                rest = candidate[len(prefix):]
                names.add(rest.split("/", 1)[0])
            entries = [self._entry(rel, name) for name in sorted(names)]
            return {"path": rel, "entries": entries}
        if method == "fs.stat":
            return self._stat_one(_rel_path(body.get("path", "")))
        if method == "fs.read":
            rel = _rel_path(body.get("path", ""))
            if rel not in self._files:
                raise GatewayError(404, f"not found: {rel}")
            data = self._files[rel]
            offset = max(0, int(body.get("offset", 0)))
            length = max(0, int(body.get("len", len(data))))
            if self._max_read_chunk is not None:
                length = min(length, self._max_read_chunk)
            chunk = data[offset:offset + length]
            eof = offset + len(chunk) >= len(data)
            return {
                "path": "/" + rel,
                "offset": offset,
                "len": len(chunk),
                "eof": eof,
                "data_base64": base64.b64encode(chunk).decode("ascii"),
                "read_only": False,
            }
        raise GatewayError(400, f"unsupported demo method: {method}")

    def close(self):
        pass


def run_mount(mountpoint, gw_factory, cache_ttl=5.0, foreground=False,
              allow_other=False, log_file=None):
    fuse_cls = require_mfusepy()
    mountpoint = os.path.abspath(mountpoint)
    if not os.path.isdir(mountpoint):
        raise RuntimeError(f"mountpoint is not an existing directory: {mountpoint}")

    if not foreground and log_file is None:
        log_file = DEFAULT_LOG_FILE
    ops = MuseFS(gw_factory=gw_factory, cache_ttl=cache_ttl, log_file=log_file)
    opts = {
        "ro": True,
        "foreground": bool(foreground),
        # Keep callbacks single-threaded alongside the lock for the single-consumer Noise gateway.
        "nothreads": True,
        "fsname": "muse-cli",
    }
    if allow_other:
        opts["allow_other"] = True

    prev_sigterm = None
    if threading.current_thread() is threading.main_thread() and getattr(mfusepy, "fuse_exit", None):
        def _on_term(_signum, _frame):
            mfusepy.fuse_exit()
        prev_sigterm = signal.signal(signal.SIGTERM, _on_term)

    try:
        fuse_cls(ops, mountpoint, **opts)
    finally:
        if prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)
        ops.close()


def run_umount(mountpoint):
    mountpoint = os.path.abspath(mountpoint)
    for binary, args in (("fusermount3", ["-u"]), ("fusermount", ["-u"]), ("umount", [])):
        exe = shutil.which(binary)
        if exe:
            cmd = [exe, *args, mountpoint]
            break
    else:
        raise RuntimeError("no unmount command found (tried fusermount3, fusermount, umount)")
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        msg = (res.stderr or res.stdout or f"exit {res.returncode}").strip()
        raise RuntimeError(msg)
