"""FUSE3 mount for the personal muse.ai VM filesystem (read-only by default, optional `--rw`; `mount` extra)."""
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
_TRANSIENT_ERRORS = (GatewayError, OSError, TimeoutError, CurlError)
_WRITE_CHUNK_BYTES = 32768
_WRITE_OPEN_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND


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


def _gateway_error_to_errno(err):
    if _is_not_found(err):
        return errno.ENOENT
    text = str(err.payload).lower()
    if err.status == 409 or "already exists" in text or "already_exists" in text:
        return errno.EEXIST
    if "not empty" in text or "enotempty" in text:
        return errno.ENOTEMPTY
    if "not a directory" in text or "enotdir" in text:
        return errno.ENOTDIR
    if "is a directory" in text or "eisdir" in text:
        return errno.EISDIR
    if err.status in (400, 422):
        return errno.EINVAL
    return errno.EIO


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


def _stat_dict(entry, is_dir=None, uid=None, gid=None, writable=False):
    kind = entry.get("kind") or entry.get("type")
    if kind is None:
        is_directory = bool(is_dir)
    else:
        is_directory = kind in ("directory", "dir")
    can_write = bool(writable) and not bool(entry.get("read_only"))
    mtime_ns = _parse_mtime_ns(entry)
    if is_directory:
        mode = stat.S_IFDIR | (0o755 if can_write else 0o555)
    else:
        mode = stat.S_IFREG | (0o644 if can_write else 0o444)
    return {
        "st_mode": mode,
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
                 clock=time.monotonic, uid=None, gid=None, log_file=None, writable=False):
        self._gw_factory = gw_factory
        self._gw = gw
        self._cache_ttl = float(cache_ttl)
        self._negative_ttl = float(negative_ttl)
        self._clock = clock
        self._uid = os.getuid() if uid is None else uid
        self._gid = os.getgid() if gid is None else gid
        self._log_file = os.path.abspath(log_file) if log_file else None
        self._writable = bool(writable)
        self._lock = threading.Lock()
        self._stat_cache = {}
        self._dir_cache = {}
        self._handles = {}
        self._next_fh = 1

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

    def _call_locked(self, method, body, retry=True):
        attempts = 2 if retry else 1
        for attempt in range(attempts):
            gw = self._ensure_gw_locked()
            try:
                return _unwrap(gw.call_json(method, body=body))
            except AuthError as e:
                self._close_gw_locked()
                self._handle_auth_error(e)
            except GatewayError as e:
                if _is_not_found(e) or (not retry and e.status in (400, 409, 422)):
                    raise
                if e.status == 401:
                    self._close_gw_locked()
                    self._handle_auth_error(e)
                if e.status == 403:
                    raise FuseOSError(errno.EACCES) from None
                if attempt == attempts - 1 or self._gw_factory is None:
                    if not retry:
                        self._close_gw_locked()
                    raise FuseOSError(errno.EIO) from None
            except _TRANSIENT_ERRORS:
                if attempt == attempts - 1 or self._gw_factory is None:
                    if not retry:
                        self._close_gw_locked()
                    raise FuseOSError(errno.EIO) from None
            # Reconnect once on transient disconnects or a sleeping VM.
            self._close_gw_locked()

    def _require_writable(self):
        if not self._writable:
            raise FuseOSError(errno.EROFS)

    def _invalidate_locked(self, path=None):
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

    def _invalidate_tree_locked(self, rel):
        self._invalidate_locked(rel)
        if not rel:
            return
        prefix = rel + "/"
        for key in [k for k in self._stat_cache if k.startswith(prefix)]:
            self._stat_cache.pop(key, None)
        for key in [k for k in self._dir_cache if k.startswith(prefix)]:
            self._dir_cache.pop(key, None)

    def _find_handle_locked(self, rel, fh=None):
        if fh and fh in self._handles:
            return self._handles[fh]
        for h in self._handles.values():
            if h["rel"] == rel and not h["unlinked"] and h["loaded"]:
                return h
        return None

    def _alloc_handle_locked(self, rel, buf=None, loaded=False, dirty=False):
        fh = self._next_fh
        self._next_fh += 1
        self._handles[fh] = {
            "rel": rel,
            "buf": buf,
            "loaded": loaded,
            "dirty": dirty,
            "unlinked": False,
            "mtime_ns": int(time.time() * 1_000_000_000),
        }
        return fh

    def _read_remote_range_locked(self, rel, size, offset):
        chunks = []
        total = 0
        cur_offset = offset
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

    def _read_all_locked(self, rel):
        out = bytearray()
        cur_offset = 0
        while True:
            try:
                data = self._call_locked("fs.read", {"path": rel, "offset": cur_offset, "len": 65536})
            except GatewayError:
                raise FuseOSError(errno.ENOENT) from None
            b64 = data.get("data_base64") if isinstance(data, dict) else None
            chunk = base64.b64decode(b64) if b64 else b""
            if not chunk:
                break
            out.extend(chunk)
            cur_offset += len(chunk)
            if data.get("eof"):
                break
        return out

    def _load_handle_locked(self, h):
        if not h["loaded"]:
            h["buf"] = self._read_all_locked(h["rel"])
            h["loaded"] = True

    def _write_bytes_locked(self, rel, data):
        if not data:
            try:
                self._call_locked("fs.write", {
                    "path": rel,
                    "overwrite": True,
                    "append": False,
                    "create_parent": False,
                    "data_base64": "",
                }, retry=False)
            except GatewayError as e:
                raise FuseOSError(_gateway_error_to_errno(e)) from None
        else:
            for off in range(0, len(data), _WRITE_CHUNK_BYTES):
                chunk = data[off:off + _WRITE_CHUNK_BYTES]
                try:
                    self._call_locked("fs.write", {
                        "path": rel,
                        "overwrite": True,
                        "append": off > 0,
                        "create_parent": False,
                        "data_base64": base64.b64encode(chunk).decode("ascii"),
                    }, retry=False)
                except GatewayError as e:
                    raise FuseOSError(_gateway_error_to_errno(e)) from None
        self._invalidate_locked(rel)
        mtime_ns = int(time.time() * 1_000_000_000)
        self._stat_cache[rel] = (
            self._clock() + self._cache_ttl,
            {
                "st_mode": stat.S_IFREG | 0o644,
                "st_nlink": 1,
                "st_size": len(data),
                "st_atime": mtime_ns,
                "st_mtime": mtime_ns,
                "st_ctime": mtime_ns,
                "st_uid": self._uid,
                "st_gid": self._gid,
            },
        )

    def _flush_handle_locked(self, h):
        if h["dirty"] and not h["unlinked"]:
            self._write_bytes_locked(h["rel"], bytes(h["buf"]))
            h["dirty"] = False

    def _getattr_locked(self, rel, fh=None):
        if not rel:
            return _stat_dict({}, is_dir=True, uid=self._uid, gid=self._gid, writable=self._writable)
        h = self._find_handle_locked(rel, fh=fh)
        if h is not None and h["loaded"]:
            return {
                "st_mode": stat.S_IFREG | 0o644,
                "st_nlink": 1,
                "st_size": len(h["buf"]),
                "st_atime": h["mtime_ns"],
                "st_mtime": h["mtime_ns"],
                "st_ctime": h["mtime_ns"],
                "st_uid": self._uid,
                "st_gid": self._gid,
            }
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
        attrs = _stat_dict(data, uid=self._uid, gid=self._gid, writable=self._writable)
        self._stat_cache[rel] = (self._clock() + self._cache_ttl, attrs)
        return dict(attrs)

    def getattr(self, path, fh=None):
        rel = _rel_path(path)
        with self._lock:
            return self._getattr_locked(rel, fh=fh)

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
                self._stat_cache[child] = (
                    expires,
                    _stat_dict(entry, uid=self._uid, gid=self._gid, writable=self._writable),
                )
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
        with self._lock:
            h = self._find_handle_locked(rel, fh=fh)
            if h is not None and h["loaded"]:
                return bytes(h["buf"][offset:offset + size])
            return self._read_remote_range_locked(rel, size, offset)

    def invalidate(self, path=None):
        with self._lock:
            self._invalidate_locked(path)

    def open(self, path, flags):
        wants_write = bool(flags & _WRITE_OPEN_FLAGS)
        if wants_write:
            self._require_writable()
        rel = _rel_path(path)
        with self._lock:
            attrs = self._getattr_locked(rel)
            if stat.S_ISDIR(attrs["st_mode"]):
                raise FuseOSError(errno.EISDIR)
            if not wants_write:
                return 0
            if not (attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
            if flags & os.O_TRUNC:
                return self._alloc_handle_locked(rel, buf=bytearray(), loaded=True, dirty=True)
            return self._alloc_handle_locked(rel, buf=None, loaded=False, dirty=False)

    def create(self, path, mode, fi=None):
        self._require_writable()
        rel = _rel_path(path)
        if not rel:
            raise FuseOSError(errno.EISDIR)
        with self._lock:
            try:
                self._call_locked("fs.write", {
                    "path": rel,
                    "overwrite": False,
                    "append": False,
                    "create_parent": False,
                    "data_base64": "",
                }, retry=False)
            except GatewayError as e:
                raise FuseOSError(_gateway_error_to_errno(e)) from None
            self._invalidate_locked(rel)
            return self._alloc_handle_locked(rel, buf=bytearray(), loaded=True, dirty=False)

    def write(self, path, data, offset, fh):
        self._require_writable()
        if offset < 0:
            raise FuseOSError(errno.EINVAL)
        rel = _rel_path(path)
        if not rel:
            raise FuseOSError(errno.EISDIR)
        with self._lock:
            h = self._handles.get(fh) if fh else None
            if h is None:
                attrs = self._getattr_locked(rel)
                if stat.S_ISDIR(attrs["st_mode"]):
                    raise FuseOSError(errno.EISDIR)
                if not (attrs["st_mode"] & stat.S_IWUSR):
                    raise FuseOSError(errno.EACCES)
                buf = self._read_all_locked(rel)
                end = offset + len(data)
                if end > len(buf):
                    buf.extend(b"\x00" * (end - len(buf)))
                buf[offset:end] = data
                self._write_bytes_locked(rel, bytes(buf))
                return len(data)
            self._load_handle_locked(h)
            buf = h["buf"]
            end = offset + len(data)
            if end > len(buf):
                buf.extend(b"\x00" * (end - len(buf)))
            buf[offset:end] = data
            h["dirty"] = True
            h["mtime_ns"] = int(time.time() * 1_000_000_000)
            return len(data)

    def truncate(self, path, length, fh=None):
        self._require_writable()
        if length < 0:
            raise FuseOSError(errno.EINVAL)
        rel = _rel_path(path)
        if not rel:
            raise FuseOSError(errno.EISDIR)
        with self._lock:
            h = self._handles.get(fh) if fh else self._find_handle_locked(rel)
            if h is not None:
                if length == 0:
                    h["buf"] = bytearray()
                    h["loaded"] = True
                else:
                    self._load_handle_locked(h)
                    cur = len(h["buf"])
                    if length < cur:
                        del h["buf"][length:]
                    elif length > cur:
                        h["buf"].extend(b"\x00" * (length - cur))
                h["dirty"] = True
                h["mtime_ns"] = int(time.time() * 1_000_000_000)
                if not fh:
                    self._flush_handle_locked(h)
                return 0
            attrs = self._getattr_locked(rel)
            if stat.S_ISDIR(attrs["st_mode"]):
                raise FuseOSError(errno.EISDIR)
            if not (attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
            if length == 0:
                buf = b""
            else:
                buf_ba = self._read_all_locked(rel)
                cur = len(buf_ba)
                if length < cur:
                    del buf_ba[length:]
                elif length > cur:
                    buf_ba.extend(b"\x00" * (length - cur))
                buf = bytes(buf_ba)
            self._write_bytes_locked(rel, buf)
            return 0

    def flush(self, path, fh):
        if not fh:
            return 0
        with self._lock:
            h = self._handles.get(fh)
            if h is not None:
                self._flush_handle_locked(h)
        return 0

    def fsync(self, path, datasync, fh):
        return self.flush(path, fh)

    def release(self, path, fh):
        if not fh:
            return 0
        with self._lock:
            h = self._handles.get(fh)
            if h is None:
                return 0
            try:
                self._flush_handle_locked(h)
            finally:
                self._handles.pop(fh, None)
        return 0

    def access(self, path, amode):
        if amode & os.W_OK and not self._writable:
            raise FuseOSError(errno.EROFS)
        attrs = self.getattr(path)
        if amode & os.W_OK and not (attrs["st_mode"] & stat.S_IWUSR):
            raise FuseOSError(errno.EACCES)
        return 0

    def statfs(self, path):
        return {
            "f_bsize": 4096,
            "f_frsize": 4096,
            "f_namemax": 255,
            "f_flag": 0 if self._writable else getattr(os, "ST_RDONLY", 0),
        }

    def mkdir(self, path, mode):
        self._require_writable()
        rel = _rel_path(path)
        if not rel:
            raise FuseOSError(errno.EEXIST)
        with self._lock:
            try:
                res = self._call_locked("fs.mkdir", {"path": rel, "recursive": False}, retry=False)
            except GatewayError as e:
                if e.status == 400 and "not a directory" in str(e.payload).lower():
                    raise FuseOSError(errno.EEXIST) from None
                raise FuseOSError(_gateway_error_to_errno(e)) from None
            if isinstance(res, dict) and res.get("created") is False:
                raise FuseOSError(errno.EEXIST)
            self._invalidate_locked(rel)
        return 0

    def unlink(self, path):
        self._require_writable()
        rel = _rel_path(path)
        if not rel:
            raise FuseOSError(errno.EISDIR)
        with self._lock:
            attrs = self._getattr_locked(rel)
            if stat.S_ISDIR(attrs["st_mode"]):
                raise FuseOSError(errno.EISDIR)
            if not (attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
            try:
                self._call_locked("fs.delete", {"path": rel, "recursive": False}, retry=False)
            except GatewayError as e:
                raise FuseOSError(_gateway_error_to_errno(e)) from None
            for h in self._handles.values():
                if h["rel"] == rel:
                    h["unlinked"] = True
                    h["dirty"] = False
            self._invalidate_locked(rel)
        return 0

    def rmdir(self, path):
        self._require_writable()
        rel = _rel_path(path)
        if not rel:
            raise FuseOSError(errno.EBUSY)
        with self._lock:
            attrs = self._getattr_locked(rel)
            if not stat.S_ISDIR(attrs["st_mode"]):
                raise FuseOSError(errno.ENOTDIR)
            if not (attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
            try:
                self._call_locked("fs.delete", {"path": rel, "recursive": False}, retry=False)
            except GatewayError as e:
                raise FuseOSError(_gateway_error_to_errno(e)) from None
            self._invalidate_tree_locked(rel)
        return 0

    def rename(self, old, new):
        self._require_writable()
        src = _rel_path(old)
        dst = _rel_path(new)
        if not src or not dst:
            raise FuseOSError(errno.EINVAL)
        with self._lock:
            if src == dst:
                self._getattr_locked(src)
                return 0
            for h in self._handles.values():
                if h["rel"] == src and not h["unlinked"]:
                    self._flush_handle_locked(h)
            src_attrs = self._getattr_locked(src)
            if not (src_attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
            src_is_dir = stat.S_ISDIR(src_attrs["st_mode"])
            try:
                dst_attrs = self._getattr_locked(dst)
            except FuseOSError as e:
                if e.errno != errno.ENOENT:
                    raise
                dst_attrs = None
            if dst_attrs is not None:
                if not (dst_attrs["st_mode"] & stat.S_IWUSR):
                    raise FuseOSError(errno.EACCES)
                dst_is_dir = stat.S_ISDIR(dst_attrs["st_mode"])
                if src_is_dir and not dst_is_dir:
                    raise FuseOSError(errno.ENOTDIR)
                if not src_is_dir and dst_is_dir:
                    raise FuseOSError(errno.EISDIR)
            try:
                self._call_locked("fs.rename", {
                    "source": src,
                    "destination": dst,
                    "create_parent": False,
                    "overwrite": True,
                }, retry=False)
            except GatewayError as e:
                raise FuseOSError(_gateway_error_to_errno(e)) from None
            src_prefix = src + "/"
            for h in self._handles.values():
                if h["rel"] == dst:
                    h["unlinked"] = True
                    h["dirty"] = False
                elif h["rel"] == src:
                    h["rel"] = dst
                elif src_is_dir and h["rel"].startswith(src_prefix):
                    h["rel"] = dst + "/" + h["rel"][len(src_prefix):]
            self._invalidate_tree_locked(src)
            self._invalidate_tree_locked(dst)
        return 0

    def utimens(self, path, times=None):
        self._require_writable()
        rel = _rel_path(path)
        with self._lock:
            attrs = self._getattr_locked(rel)
            if not (attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
        return 0

    def chmod(self, path, mode):
        self._require_writable()
        rel = _rel_path(path)
        with self._lock:
            attrs = self._getattr_locked(rel)
            if not (attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
        return 0

    def chown(self, path, uid, gid):
        self._require_writable()
        rel = _rel_path(path)
        with self._lock:
            attrs = self._getattr_locked(rel)
            if not (attrs["st_mode"] & stat.S_IWUSR):
                raise FuseOSError(errno.EACCES)
        if uid not in (-1, self._uid) or gid not in (-1, self._gid):
            raise FuseOSError(errno.EPERM)
        return 0

    def _unsupported(self, *args, **kwargs):
        self._require_writable()
        raise FuseOSError(errno.ENOSYS)

    mknod = _unsupported
    link = _unsupported
    symlink = _unsupported
    setxattr = _unsupported
    removexattr = _unsupported
    fallocate = _unsupported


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

    def __init__(self, files=None, max_read_chunk=None, read_only_paths=None):
        self._files = dict(_default_demo_files() if files is None else files)
        self._max_read_chunk = max_read_chunk
        self._read_only = {_rel_path(p) for p in (read_only_paths or ())}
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
        ro = full in self._read_only
        if full in self._dirs:
            return {
                "name": name,
                "type": "directory",
                "modifiedAt": self._mtime_iso,
                "read_only": ro,
            }
        return {
            "name": name,
            "type": "file",
            "size": len(self._files[full]),
            "modifiedAt": self._mtime_iso,
            "read_only": ro,
        }

    def _stat_one(self, rel):
        ro = rel in self._read_only
        if rel in self._dirs:
            return {
                "path": "/" + rel if rel else "/",
                "kind": "directory",
                "size": 0,
                "modified_ms": self._mtime_ms,
                "read_only": ro,
            }
        if rel in self._files:
            return {
                "path": "/" + rel,
                "kind": "file",
                "size": len(self._files[rel]),
                "modified_ms": self._mtime_ms,
                "read_only": ro,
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
                "read_only": rel in self._read_only,
            }
        if method == "fs.write":
            rel = _rel_path(body.get("path", ""))
            if not rel:
                raise GatewayError(400, "path is a directory")
            if rel in self._read_only:
                raise GatewayError(403, f"read-only path: {rel}")
            if rel in self._dirs:
                raise GatewayError(400, "path is a directory")
            overwrite = bool(body.get("overwrite"))
            append = bool(body.get("append"))
            create_parent = bool(body.get("create_parent"))
            parent = posixpath.dirname(rel)
            parent = "" if parent == "." else parent
            if parent not in self._dirs:
                if not create_parent:
                    raise GatewayError(404, "path not found")
                cur = parent
                while cur and cur != ".":
                    self._dirs.add(cur)
                    cur = posixpath.dirname(cur)
            if rel in self._files and not overwrite and not append:
                raise GatewayError(409, "path already exists")
            if "data_base64" in body and body["data_base64"] is not None:
                raw = base64.b64decode(body["data_base64"])
            elif "text" in body and body["text"] is not None:
                raw = str(body["text"]).encode("utf-8")
            else:
                raise GatewayError(400, "missing payload: provide data_base64 or text")
            if append and rel in self._files:
                self._files[rel] = self._files[rel] + raw
            else:
                self._files[rel] = raw
            return {"path": "/" + rel, "bytes_written": len(raw), "append": append}
        if method == "fs.mkdir":
            rel = _rel_path(body.get("path", ""))
            recursive = bool(body.get("recursive"))
            if not rel or rel in self._dirs:
                return {"path": "/" + rel if rel else "/", "created": False}
            if rel in self._files:
                raise GatewayError(400, "path is not a directory")
            parent = posixpath.dirname(rel)
            parent = "" if parent == "." else parent
            if parent not in self._dirs:
                if not recursive:
                    raise GatewayError(404, "path not found")
                cur = parent
                while cur and cur != ".":
                    self._dirs.add(cur)
                    cur = posixpath.dirname(cur)
            self._dirs.add(rel)
            return {"path": "/" + rel, "created": True}
        if method == "fs.delete":
            rel = _rel_path(body.get("path", ""))
            recursive = bool(body.get("recursive"))
            if rel in self._read_only:
                raise GatewayError(403, f"read-only path: {rel}")
            if rel in self._files:
                self._files.pop(rel, None)
                return {"path": "/" + rel}
            if rel in self._dirs:
                prefix = rel + "/"
                children = [p for p in (*self._dirs, *self._files) if p.startswith(prefix)]
                if children and not recursive:
                    raise GatewayError(400, "directory not empty")
                for p in children:
                    self._files.pop(p, None)
                    self._dirs.discard(p)
                if rel:
                    self._dirs.discard(rel)
                return {"path": "/" + rel}
            # Matches live server idempotency on missing path.
            return {"path": "/" + rel}
        if method == "fs.rename":
            src = _rel_path(body.get("source", ""))
            dst = _rel_path(body.get("destination", ""))
            create_parent = bool(body.get("create_parent"))
            overwrite = bool(body.get("overwrite"))
            if not src or (src not in self._files and src not in self._dirs):
                raise GatewayError(404, "path not found")
            if src in self._read_only or dst in self._read_only:
                raise GatewayError(403, "read-only path")
            parent = posixpath.dirname(dst)
            parent = "" if parent == "." else parent
            if parent not in self._dirs:
                if not create_parent:
                    raise GatewayError(404, "path not found")
                cur = parent
                while cur and cur != ".":
                    self._dirs.add(cur)
                    cur = posixpath.dirname(cur)
            dst_exists = dst in self._files or dst in self._dirs
            if dst_exists and not overwrite:
                raise GatewayError(409, "destination already exists")
            if src in self._files:
                self._files[dst] = self._files.pop(src)
                self._dirs.discard(dst)
            else:
                if dst in self._dirs:
                    prefix = dst + "/"
                    if any(p.startswith(prefix) for p in (*self._dirs, *self._files)):
                        raise GatewayError(400, "directory not empty")
                self._files.pop(dst, None)
                self._dirs.discard(src)
                self._dirs.add(dst)
                prefix = src + "/"
                for p in list(self._dirs):
                    if p.startswith(prefix):
                        self._dirs.discard(p)
                        self._dirs.add(dst + "/" + p[len(prefix):])
                for p in list(self._files):
                    if p.startswith(prefix):
                        self._files[dst + "/" + p[len(prefix):]] = self._files.pop(p)
            return {"source": "/" + src, "destination": "/" + dst}
        raise GatewayError(400, f"unsupported demo method: {method}")

    def close(self):
        pass


def run_mount(mountpoint, gw_factory, cache_ttl=5.0, foreground=False,
              allow_other=False, log_file=None, writable=False):
    fuse_cls = require_mfusepy()
    mountpoint = os.path.abspath(mountpoint)
    if not os.path.isdir(mountpoint):
        raise RuntimeError(f"mountpoint is not an existing directory: {mountpoint}")

    ops = MuseFS(
        gw_factory=gw_factory,
        cache_ttl=cache_ttl,
        log_file=None if foreground else log_file,
        writable=writable,
    )
    opts = {
        "foreground": bool(foreground),
        # Keep callbacks single-threaded alongside the lock for the single-consumer Noise gateway.
        "nothreads": True,
        "fsname": "muse-cli",
    }
    if not writable:
        opts["ro"] = True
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
