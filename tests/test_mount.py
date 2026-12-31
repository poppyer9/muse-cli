import base64
import contextlib
import errno
import io
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from muse_cli.gateway import AuthError, GatewayError
from muse_cli import cli, mount


@contextlib.contextmanager
def _workspace_tempdir(prefix):
    base = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "tmp"))
    created_base = not os.path.exists(base)
    os.makedirs(base, exist_ok=True)
    try:
        with tempfile.TemporaryDirectory(prefix=prefix, dir=base) as tmpdir:
            yield tmpdir
    finally:
        if created_base:
            try:
                os.rmdir(base)
            except OSError:
                pass


class FakeClock:
    def __init__(self, start=100.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class FakeGateway:
    def __init__(self, tree=None, max_read_chunk=None):
        self.tree = tree if tree is not None else {}
        self.max_read_chunk = max_read_chunk
        self.calls = []
        self.closed = False

    def call_json(self, method, path_params=None, body=None, query=None, timeout=None):
        self.calls.append((method, dict(body or {})))
        path = (body or {}).get("path", "")
        if method == "fs.list":
            node = self.tree.get(path)
            if node is None or node["kind"] != "directory":
                raise GatewayError(404, f"not found: {path}")
            return {"path": path, "entries": list(node["entries"])}
        if method == "fs.stat":
            node = self.tree.get(path)
            if node is None:
                raise GatewayError(404, f"not found: {path}")
            if node["kind"] == "directory":
                return {
                    "path": "/" + path if path else "/",
                    "kind": "directory",
                    "size": 0,
                    "modified_ms": node.get("modified_ms", 1793333156000),
                    "read_only": False,
                }
            return {
                "path": "/" + path,
                "kind": "file",
                "size": len(node["data"]),
                "modified_ms": node.get("modified_ms", 1793333156763),
                "read_only": False,
            }
        if method == "fs.read":
            node = self.tree.get(path)
            if node is None or node["kind"] != "file":
                raise GatewayError(404, f"not found: {path}")
            data = node["data"]
            offset = int((body or {}).get("offset", 0))
            length = int((body or {}).get("len", len(data)))
            if self.max_read_chunk is not None:
                length = min(length, self.max_read_chunk)
            chunk = data[offset:offset + length]
            eof = offset + len(chunk) >= len(data)
            return {
                "path": "/" + path,
                "offset": offset,
                "len": len(chunk),
                "eof": eof,
                "data_base64": base64.b64encode(chunk).decode("ascii"),
                "read_only": False,
            }
        raise GatewayError(400, f"unexpected method: {method}")

    def close(self):
        self.closed = True


def sample_tree():
    return {
        "": {
            "kind": "directory",
            "modified_ms": 1793333156000,
            "entries": [
                {
                    "name": "AGENTS.md",
                    "type": "file",
                    "size": 11,
                    "modifiedAt": "2026-10-30T04:05:56.763Z",
                    "read_only": False,
                },
                {
                    "name": "workspace",
                    "type": "directory",
                    "modifiedAt": "2026-12-28T13:23:08.790Z",
                    "read_only": False,
                },
            ],
        },
        "AGENTS.md": {
            "kind": "file",
            "data": b"hello muse\n",
            "modified_ms": 1793333156763,
        },
        "workspace": {
            "kind": "directory",
            "modified_ms": 1798464188790,
            "entries": [
                {
                    "name": "notes.txt",
                    "type": "file",
                    "size": 26,
                    "modifiedAt": "2026-12-28T13:23:08.790Z",
                    "read_only": False,
                },
            ],
        },
        "workspace/notes.txt": {
            "kind": "file",
            "data": b"abcdefghijklmnopqrstuvwxyz",
            "modified_ms": 1798464188790,
        },
    }


class MuseFSReadMetaTest(unittest.TestCase):
    def test_readdir_warms_getattr_cache_and_maps_modes_and_times(self):
        clock = FakeClock()
        gw = FakeGateway(sample_tree())
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=clock, uid=1000, gid=1000)

        names = fs.readdir("/", 0)
        self.assertEqual(names, [".", "..", "AGENTS.md", "workspace"])

        root_st = fs.getattr("/")
        self.assertEqual(root_st["st_mode"], stat.S_IFDIR | 0o555)
        self.assertEqual(root_st["st_nlink"], 2)

        file_st = fs.getattr("/AGENTS.md")
        self.assertEqual(file_st["st_mode"], stat.S_IFREG | 0o444)
        self.assertEqual(file_st["st_size"], 11)
        self.assertEqual(file_st["st_nlink"], 1)
        self.assertEqual(file_st["st_mtime"], 1793333156763 * 1_000_000)

        dir_st = fs.getattr("/workspace")
        self.assertEqual(dir_st["st_mode"], stat.S_IFDIR | 0o555)
        self.assertEqual(dir_st["st_nlink"], 2)

        # Walking entries returned by readdir must not issue any fs.stat calls.
        stat_calls = [c for c in gw.calls if c[0] == "fs.stat"]
        self.assertEqual(stat_calls, [])

    def test_getattr_uncached_file_and_missing_returns_enoent(self):
        gw = FakeGateway(sample_tree())
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)

        st = fs.getattr("/workspace/notes.txt")
        self.assertEqual(st["st_mode"], stat.S_IFREG | 0o444)
        self.assertEqual(st["st_size"], 26)
        self.assertEqual(st["st_mtime"], 1798464188790 * 1_000_000)

        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.getattr("/does-not-exist")
        self.assertEqual(ctx.exception.errno, errno.ENOENT)


class MuseFSReadDataTest(unittest.TestCase):
    def test_read_offset_size_and_multi_chunk_loop(self):
        gw = FakeGateway(sample_tree(), max_read_chunk=4)
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)

        data = fs.read("/workspace/notes.txt", 10, 3, 0)
        self.assertEqual(data, b"defghijklm")
        read_offsets = [body["offset"] for method, body in gw.calls if method == "fs.read"]
        self.assertEqual(read_offsets, [3, 7, 11])

        # Reading past EOF returns remaining bytes only.
        tail = fs.read("/workspace/notes.txt", 10, 23, 0)
        self.assertEqual(tail, b"xyz")

    def test_read_empty_file_and_missing_file(self):
        tree = sample_tree()
        tree["empty.txt"] = {"kind": "file", "data": b"", "modified_ms": 1793333156000}
        gw = FakeGateway(tree)
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)

        self.assertEqual(fs.read("/empty.txt", 64, 0, 0), b"")
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.read("/nope.txt", 64, 0, 0)
        self.assertEqual(ctx.exception.errno, errno.ENOENT)

    def test_read_stops_if_server_returns_empty_chunk_without_eof(self):
        class StuckGateway(FakeGateway):
            def call_json(self, method, path_params=None, body=None, query=None, timeout=None):
                self.calls.append((method, dict(body or {})))
                return {"offset": 0, "len": 0, "eof": False, "data_base64": ""}

        gw = StuckGateway()
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        self.assertEqual(fs.read("/stuck.txt", 16, 0, 0), b"")
        self.assertEqual(len(gw.calls), 1)


class MuseFSCacheAndReadOnlyTest(unittest.TestCase):
    def test_negative_cache_and_ttl_expiry(self):
        clock = FakeClock()
        gw = FakeGateway(sample_tree())
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, negative_ttl=2.0, clock=clock, uid=1000, gid=1000)

        with self.assertRaises(mount.FuseOSError):
            fs.getattr("/.git")
        with self.assertRaises(mount.FuseOSError):
            fs.getattr("/.git")
        self.assertEqual(len(gw.calls), 1)

        clock.advance(2.1)
        with self.assertRaises(mount.FuseOSError):
            fs.getattr("/.git")
        self.assertEqual(len(gw.calls), 2)

        fs.readdir("/", 0)
        self.assertEqual(len([c for c in gw.calls if c[0] == "fs.list"]), 1)
        fs.readdir("/", 0)
        self.assertEqual(len([c for c in gw.calls if c[0] == "fs.list"]), 1)

        clock.advance(5.1)
        fs.readdir("/", 0)
        self.assertEqual(len([c for c in gw.calls if c[0] == "fs.list"]), 2)

        fs.invalidate("/AGENTS.md")
        fs.getattr("/AGENTS.md")
        self.assertEqual([c for c in gw.calls if c[0] == "fs.stat"][-1][1], {"path": "AGENTS.md"})
        fs.readdir("/", 0)
        self.assertEqual(len([c for c in gw.calls if c[0] == "fs.list"]), 3)

    def test_mutating_ops_and_write_open_fail_with_erofs_without_gateway(self):
        gw = FakeGateway(sample_tree())
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)

        ops = [
            lambda: fs.write("/AGENTS.md", b"x", 0, 0),
            lambda: fs.create("/new.txt", 0o644),
            lambda: fs.truncate("/AGENTS.md", 0),
            lambda: fs.unlink("/AGENTS.md"),
            lambda: fs.mkdir("/newdir", 0o755),
            lambda: fs.rmdir("/workspace"),
            lambda: fs.rename("/AGENTS.md", "/B.md"),
            lambda: fs.chmod("/AGENTS.md", 0o644),
            lambda: fs.chown("/AGENTS.md", 0, 0),
            lambda: fs.mknod("/dev", stat.S_IFREG | 0o644, 0),
            lambda: fs.link("/link", "/AGENTS.md"),
            lambda: fs.symlink("/sym", "/AGENTS.md"),
            lambda: fs.utimens("/AGENTS.md"),
            lambda: fs.setxattr("/AGENTS.md", "user.x", b"1", 0),
            lambda: fs.removexattr("/AGENTS.md", "user.x"),
            lambda: fs.fallocate("/AGENTS.md", 0, 0, 10, 0),
            lambda: fs.open("/AGENTS.md", os.O_WRONLY),
            lambda: fs.open("/AGENTS.md", os.O_RDWR),
            lambda: fs.access("/AGENTS.md", os.W_OK),
        ]
        for op in ops:
            with self.assertRaises(mount.FuseOSError) as ctx:
                op()
            self.assertEqual(ctx.exception.errno, errno.EROFS)

        self.assertEqual(gw.calls, [])

        self.assertEqual(fs.open("/AGENTS.md", os.O_RDONLY), 0)
        self.assertEqual(fs.access("/AGENTS.md", os.R_OK), 0)
        self.assertIn("f_namemax", fs.statfs("/"))


class MuseFSResilienceAndCliTest(unittest.TestCase):
    def test_transient_disconnect_reconnects_once_and_succeeds(self):
        first = FakeGateway(sample_tree())
        second = FakeGateway(sample_tree())
        created = [first, second]
        calls = {"n": 0}

        def flaky(method, path_params=None, body=None, query=None, timeout=None):
            calls["n"] += 1
            if calls["n"] == 1:
                raise GatewayError(503, "vm sleeping")
            return FakeGateway.call_json(first, method, path_params, body, query, timeout)

        first.call_json = flaky

        def factory():
            return created.pop(0)

        fs = mount.MuseFS(gw_factory=factory, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        st = fs.getattr("/AGENTS.md")
        self.assertEqual(st["st_size"], 11)
        self.assertTrue(first.closed)
        self.assertFalse(second.closed)
        fs.close()
        self.assertTrue(second.closed)

    def test_persistent_failure_raises_eio(self):
        def factory():
            gw = FakeGateway()
            def fail(*a, **kw):
                raise GatewayError(503, "down")
            gw.call_json = fail
            return gw

        fs = mount.MuseFS(gw_factory=factory, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.getattr("/AGENTS.md")
        self.assertEqual(ctx.exception.errno, errno.EIO)

    def test_auth_error_logs_hint_and_raises_eacces(self):
        gw = FakeGateway()
        def deny(*a, **kw):
            raise AuthError("cookies expired")
        gw.call_json = deny

        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        buf = io.StringIO()
        with patch("sys.stderr", buf):
            with self.assertRaises(mount.FuseOSError) as ctx:
                fs.getattr("/AGENTS.md")
        self.assertEqual(ctx.exception.errno, errno.EACCES)
        self.assertIn("muse-cli auth export", buf.getvalue())
        self.assertTrue(gw.closed)

    def test_gateway_401_closes_gw_and_logs_hint_while_403_keeps_gw_open(self):
        gw401 = FakeGateway()
        def unauth(*a, **kw):
            raise GatewayError(401, "expired")
        gw401.call_json = unauth
        fs = mount.MuseFS(gw=gw401, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        buf = io.StringIO()
        with patch("sys.stderr", buf):
            with self.assertRaises(mount.FuseOSError) as ctx:
                fs.getattr("/AGENTS.md")
        self.assertEqual(ctx.exception.errno, errno.EACCES)
        self.assertIn("muse-cli auth export", buf.getvalue())
        self.assertTrue(gw401.closed)

        gw403 = FakeGateway()
        def forbid(*a, **kw):
            raise GatewayError(403, "forbidden")
        gw403.call_json = forbid
        fs2 = mount.MuseFS(gw=gw403, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs2.getattr("/AGENTS.md")
        self.assertEqual(ctx.exception.errno, errno.EACCES)
        self.assertFalse(gw403.closed)

    def test_cmd_mount_checks_mfusepy_before_load_config(self):
        args = cli.build_parser().parse_args(["mount", "mnt"])
        buf = io.StringIO()
        with patch.object(mount, "FUSE", None), \
             patch.object(cli, "load_config") as mock_load, \
             patch("sys.stderr", buf):
            with self.assertRaises(SystemExit) as ctx:
                cli.cmd_mount(args)
        self.assertEqual(ctx.exception.code, 2)
        mock_load.assert_not_called()
        self.assertIn("muse-cli[mount]", buf.getvalue())

    def test_concurrent_calls_are_serialized(self):
        active = 0
        max_active = 0
        guard = threading.Lock()
        gw = FakeGateway(sample_tree())
        real_call = gw.call_json

        def slow_call(method, path_params=None, body=None, query=None, timeout=None):
            nonlocal active, max_active
            with guard:
                active += 1
                max_active = max(max_active, active)
            try:
                time.sleep(0.01)
                return real_call(method, path_params, body, query, timeout)
            finally:
                with guard:
                    active -= 1

        gw.call_json = slow_call
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        errors = []

        def worker():
            try:
                fs.read("/workspace/notes.txt", 10, 0, 0)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        self.assertEqual(max_active, 1)

    def test_missing_mfusepy_reports_install_hint(self):
        with patch.object(mount, "FUSE", None):
            with self.assertRaisesRegex(RuntimeError, r"muse-cli\[mount\]"):
                mount.require_mfusepy()

    def test_cli_registers_mount_subcommand_without_requiring_mfusepy(self):
        default_args = cli.build_parser().parse_args(["mount", "--demo", "mnt"])
        self.assertEqual(default_args.cmd, "mount")
        self.assertEqual(default_args.mountpoint, "mnt")
        self.assertTrue(default_args.demo)
        self.assertEqual(default_args.cache_ttl, 5.0)
        self.assertFalse(default_args.foreground)
        self.assertFalse(default_args.rw)

        fg_args = cli.build_parser().parse_args(["mount", "--cache-ttl", "3", "-f", "--rw", "mnt"])
        self.assertEqual(fg_args.cache_ttl, 3.0)
        self.assertTrue(fg_args.foreground)
        self.assertTrue(fg_args.rw)

    def test_cmd_mount_passes_writable_flag(self):
        args = cli.build_parser().parse_args(["mount", "--demo", "--rw", "mnt"])
        with patch.object(mount, "FUSE", object()), \
             patch.object(mount, "run_mount") as mock_run:
            cli.cmd_mount(args)
        self.assertTrue(mock_run.call_args.kwargs["writable"])

    def test_auth_error_writes_to_log_file_in_background_mode(self):
        gw = FakeGateway()
        def deny(*a, **kw):
            raise AuthError("cookies expired")
        gw.call_json = deny

        with _workspace_tempdir("muse-log-") as tmpdir:
            rel_log = os.path.relpath(os.path.join(tmpdir, "mount.log"))
            fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000,
                              log_file=rel_log)
            self.assertTrue(os.path.isabs(fs._log_file))
            buf = io.StringIO()
            with patch("sys.stderr", buf):
                with self.assertRaises(mount.FuseOSError) as ctx:
                    fs.getattr("/AGENTS.md")
            self.assertEqual(ctx.exception.errno, errno.EACCES)
            self.assertEqual(buf.getvalue(), "")
            with open(fs._log_file, encoding="utf-8") as fh:
                text = fh.read()
            self.assertRegex(text, r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} muse-cli mount: ")
            self.assertIn("muse-cli auth export", text)
            self.assertEqual(stat.S_IMODE(os.stat(fs._log_file).st_mode), 0o600)

    def test_run_unmount_prefers_fusermount3_and_falls_back_to_umount(self):
        ok = subprocess.CompletedProcess([], 0, "", "")
        with patch.object(mount.shutil, "which", side_effect=lambda c: "/usr/bin/fusermount3" if c == "fusermount3" else None), \
             patch.object(mount.subprocess, "run", return_value=ok) as mock_run:
            mount.run_unmount("mnt")
        mock_run.assert_called_once_with(
            ["/usr/bin/fusermount3", "-u", os.path.abspath("mnt")],
            capture_output=True, text=True,
        )

        with patch.object(mount.shutil, "which", side_effect=lambda c: "/sbin/umount" if c == "umount" else None), \
             patch.object(mount.subprocess, "run", return_value=ok) as mock_run:
            mount.run_unmount("mnt")
        mock_run.assert_called_once_with(
            ["/sbin/umount", os.path.abspath("mnt")],
            capture_output=True, text=True,
        )

        fail = subprocess.CompletedProcess([], 1, "", "fusermount3: entry not found\n")
        with patch.object(mount.shutil, "which", return_value="/usr/bin/fusermount3"), \
             patch.object(mount.subprocess, "run", return_value=fail):
            with self.assertRaisesRegex(RuntimeError, "entry not found"):
                mount.run_unmount("mnt")

    def test_cli_unmount_works_without_mfusepy(self):
        args = cli.build_parser().parse_args(["unmount", "mnt"])
        self.assertEqual(args.cmd, "unmount")
        self.assertEqual(args.mountpoint, "mnt")
        with patch.object(mount, "FUSE", None), \
             patch.object(mount, "run_unmount") as mock_unmount:
            cli.cmd_unmount(args)
        mock_unmount.assert_called_once_with("mnt")

    def test_demo_gateway_serves_tree_and_chunks(self):
        gw = mount.DemoGateway(max_read_chunk=8)
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        names = fs.readdir("/", 0)
        self.assertIn("AGENTS.md", names)
        self.assertIn("memory", names)
        data = fs.read("/AGENTS.md", 1024, 0, 0)
        self.assertIn(b"Muse", data)
        gw.close()


class MuseFSWritableTest(unittest.TestCase):
    def test_writable_modes_remote_read_only_access_and_statfs(self):
        gw = mount.DemoGateway(
            files={"AGENTS.md": b"hello", "locked.txt": b"nope"},
            read_only_paths={"locked.txt"},
        )
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        self.assertEqual(fs.getattr("/")["st_mode"], stat.S_IFDIR | 0o755)
        self.assertEqual(fs.getattr("/AGENTS.md")["st_mode"], stat.S_IFREG | 0o644)
        self.assertEqual(fs.getattr("/locked.txt")["st_mode"], stat.S_IFREG | 0o444)
        self.assertEqual(fs.statfs("/")["f_flag"], 0)

        self.assertEqual(fs.access("/AGENTS.md", os.W_OK), 0)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.access("/locked.txt", os.W_OK)
        self.assertEqual(ctx.exception.errno, errno.EACCES)

        # readdir must preserve remote read_only bits in the warmed stat cache too.
        fs.invalidate()
        fs.readdir("/", 0)
        self.assertEqual(fs.getattr("/AGENTS.md")["st_mode"], stat.S_IFREG | 0o644)
        self.assertEqual(fs.getattr("/locked.txt")["st_mode"], stat.S_IFREG | 0o444)

    def test_create_random_write_read_buffer_and_flush_to_gateway(self):
        gw = mount.DemoGateway(files={"AGENTS.md": b"hello"})
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        fs.readdir("/", 0)
        fh = fs.create("/new.txt", 0o644)
        self.assertGreater(fh, 0)
        self.assertEqual(fs.write("/new.txt", b"world", 6, fh), 5)
        self.assertEqual(fs.write("/new.txt", b"hello ", 0, fh), 6)

        # Before flush, getattr and read reflect the in-flight buffer.
        self.assertEqual(fs.getattr("/new.txt", fh)["st_size"], 11)
        self.assertEqual(fs.read("/new.txt", 20, 0, fh), b"hello world")

        fs.flush("/new.txt", fh)
        fs.release("/new.txt", fh)

        self.assertIn("new.txt", fs.readdir("/", 0))
        self.assertEqual(fs.read("/new.txt", 20, 0, 0), b"hello world")
        self.assertEqual(fs.getattr("/new.txt")["st_size"], 11)

    def test_large_binary_write_chunks_at_32kib_with_append(self):
        calls = []
        gw = mount.DemoGateway(files={})
        real_call = gw.call_json

        def record(method, path_params=None, body=None, query=None, timeout=None):
            if method == "fs.write":
                calls.append(dict(body or {}))
            return real_call(method, path_params, body, query, timeout)

        gw.call_json = record
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        payload = bytes((i * 29) & 0xFF for i in range(80000))
        fh = fs.create("/big.bin", 0o644)
        calls.clear()
        self.assertEqual(fs.write("/big.bin", payload, 0, fh), len(payload))
        fs.flush("/big.bin", fh)
        fs.release("/big.bin", fh)

        self.assertEqual([c["append"] for c in calls], [False, True, True])
        self.assertEqual(
            [len(base64.b64decode(c["data_base64"])) for c in calls],
            [32768, 32768, 80000 - 65536],
        )
        self.assertEqual(fs.read("/big.bin", len(payload) + 16, 0, 0), payload)

    def test_open_patch_truncate_and_remote_read_only_rejection(self):
        gw = mount.DemoGateway(
            files={"edit.txt": b"0123456789", "locked.txt": b"secret"},
            read_only_paths={"locked.txt"},
        )
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        # Random-offset patch via O_RDWR without truncation
        fh = fs.open("/edit.txt", os.O_RDWR)
        self.assertEqual(fs.write("/edit.txt", b"AB", 3, fh), 2)
        self.assertEqual(fs.read("/edit.txt", 10, 0, fh), b"012AB56789")
        fs.fsync("/edit.txt", 0, fh)
        fs.release("/edit.txt", fh)
        self.assertEqual(fs.read("/edit.txt", 10, 0, 0), b"012AB56789")

        # Standalone truncate shrink + zero-extend
        fs.truncate("/edit.txt", 4)
        self.assertEqual(fs.read("/edit.txt", 10, 0, 0), b"012A")
        fs.truncate("/edit.txt", 6)
        self.assertEqual(fs.read("/edit.txt", 10, 0, 0), b"012A\x00\x00")

        # O_WRONLY | O_TRUNC with no write still truncates to 0 bytes on release
        fh2 = fs.open("/edit.txt", os.O_WRONLY | os.O_TRUNC)
        fs.release("/edit.txt", fh2)
        self.assertEqual(fs.read("/edit.txt", 10, 0, 0), b"")
        self.assertEqual(fs.getattr("/edit.txt")["st_size"], 0)

        # Remote read_only file rejects writable open and truncate with EACCES
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.open("/locked.txt", os.O_WRONLY)
        self.assertEqual(ctx.exception.errno, errno.EACCES)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.truncate("/locked.txt", 0)
        self.assertEqual(ctx.exception.errno, errno.EACCES)
        self.assertEqual(fs.read("/locked.txt", 10, 0, 0), b"secret")

    def test_mkdir_rmdir_and_unlink_posix_semantics(self):
        gw = mount.DemoGateway(
            files={"sub/a.txt": b"hi", "locked.txt": b"ro"},
            read_only_paths={"locked.txt"},
        )
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        # mkdir new dir, duplicate -> EEXIST, existing file -> EEXIST, missing parent -> ENOENT
        fs.readdir("/", 0)
        fs.mkdir("/newdir", 0o755)
        self.assertIn("newdir", fs.readdir("/", 0))
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.mkdir("/newdir", 0o755)
        self.assertEqual(ctx.exception.errno, errno.EEXIST)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.mkdir("/locked.txt", 0o755)
        self.assertEqual(ctx.exception.errno, errno.EEXIST)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.mkdir("/missing/child", 0o755)
        self.assertEqual(ctx.exception.errno, errno.ENOENT)

        # rmdir non-empty -> ENOTEMPTY, file -> ENOTDIR, missing -> ENOENT, root -> EBUSY
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rmdir("/sub")
        self.assertEqual(ctx.exception.errno, errno.ENOTEMPTY)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rmdir("/sub/a.txt")
        self.assertEqual(ctx.exception.errno, errno.ENOTDIR)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rmdir("/no-such-dir")
        self.assertEqual(ctx.exception.errno, errno.ENOENT)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rmdir("/")
        self.assertEqual(ctx.exception.errno, errno.EBUSY)

        # unlink dir -> EISDIR, missing -> ENOENT, read_only -> EACCES
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.unlink("/sub")
        self.assertEqual(ctx.exception.errno, errno.EISDIR)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.unlink("/no-such-file")
        self.assertEqual(ctx.exception.errno, errno.ENOENT)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.unlink("/locked.txt")
        self.assertEqual(ctx.exception.errno, errno.EACCES)

        # unlink file then rmdir now-empty dir
        fs.unlink("/sub/a.txt")
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.getattr("/sub/a.txt")
        self.assertEqual(ctx.exception.errno, errno.ENOENT)
        fs.rmdir("/sub")
        self.assertNotIn("sub", fs.readdir("/", 0))

        # unlinking an open dirty file must not resurrect it on release
        fh = fs.create("/ephemeral.txt", 0o644)
        fs.write("/ephemeral.txt", b"temp", 0, fh)
        fs.unlink("/ephemeral.txt")
        fs.release("/ephemeral.txt", fh)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.getattr("/ephemeral.txt")
        self.assertEqual(ctx.exception.errno, errno.ENOENT)

    def test_rename_atomic_overwrite_dirty_flush_and_subtree_invalidation(self):
        gw = mount.DemoGateway(
            files={"a.txt": b"old-a", "b.txt": b"old-b", "d1/inner.txt": b"in", "locked.txt": b"ro"},
            read_only_paths={"locked.txt"},
        )
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        # Flush dirty handle before rename and atomically overwrite existing file
        fh = fs.open("/a.txt", os.O_WRONLY | os.O_TRUNC)
        fs.write("/a.txt", b"fresh-a", 0, fh)
        fs.rename("/a.txt", "/b.txt")
        fs.release("/b.txt", fh)
        self.assertEqual(fs.read("/b.txt", 20, 0, 0), b"fresh-a")
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.getattr("/a.txt")
        self.assertEqual(ctx.exception.errno, errno.ENOENT)

        # Rename directory invalidates cached children under old path
        self.assertEqual(fs.getattr("/d1/inner.txt")["st_size"], 2)
        fs.rename("/d1", "/d2")
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.getattr("/d1/inner.txt")
        self.assertEqual(ctx.exception.errno, errno.ENOENT)
        self.assertEqual(fs.read("/d2/inner.txt", 10, 0, 0), b"in")

        # Type mismatch & read_only target protections
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rename("/b.txt", "/d2")
        self.assertEqual(ctx.exception.errno, errno.EISDIR)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rename("/d2", "/b.txt")
        self.assertEqual(ctx.exception.errno, errno.ENOTDIR)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rename("/b.txt", "/locked.txt")
        self.assertEqual(ctx.exception.errno, errno.EACCES)

    def test_metadata_noops_and_unsupported_ops_in_rw_mode(self):
        gw = mount.DemoGateway(
            files={"a.txt": b"x", "locked.txt": b"ro"},
            read_only_paths={"locked.txt"},
        )
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        self.assertEqual(fs.utimens("/a.txt"), 0)
        self.assertEqual(fs.chmod("/a.txt", 0o600), 0)
        self.assertEqual(fs.chown("/a.txt", 1000, 1000), 0)
        self.assertEqual(fs.chown("/a.txt", -1, -1), 0)

        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.chown("/a.txt", 0, 0)
        self.assertEqual(ctx.exception.errno, errno.EPERM)

        for op in (lambda: fs.utimens("/locked.txt"), lambda: fs.chmod("/locked.txt", 0o644)):
            with self.assertRaises(mount.FuseOSError) as ctx:
                op()
            self.assertEqual(ctx.exception.errno, errno.EACCES)

        for op in (
            lambda: fs.symlink("/sym", "/a.txt"),
            lambda: fs.link("/lnk", "/a.txt"),
            lambda: fs.mknod("/dev", stat.S_IFREG | 0o644, 0),
            lambda: fs.setxattr("/a.txt", "user.x", b"1", 0),
            lambda: fs.removexattr("/a.txt", "user.x"),
            lambda: fs.fallocate("/a.txt", 0, 0, 10, 0),
        ):
            with self.assertRaises(mount.FuseOSError) as ctx:
                op()
            self.assertEqual(ctx.exception.errno, errno.ENOSYS)

    def test_mutating_calls_do_not_blindly_retry_on_transient_error(self):
        attempts = []

        def factory():
            gw = mount.DemoGateway(files={"a.txt": b"x"})
            def flaky(method, path_params=None, body=None, query=None, timeout=None):
                attempts.append(method)
                if method == "fs.mkdir":
                    raise GatewayError(503, "dropped mid-flight")
                return mount.DemoGateway.call_json(gw, method, path_params, body, query, timeout)
            gw.call_json = flaky
            return gw

        fs = mount.MuseFS(gw_factory=factory, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.mkdir("/newdir", 0o755)
        self.assertEqual(ctx.exception.errno, errno.EIO)
        self.assertEqual(attempts, ["fs.mkdir"])

    def test_review_fixes_multi_handle_path_none_parent_ro_chunk_fail_and_rename_self(self):
        # 1. Shared buffer across multiple writable handles + path-based truncate
        gw = mount.DemoGateway(
            files={"shared.txt": b"0123456789", "ro_dir/item.txt": b"in", "file.txt": b"f"},
            read_only_paths={"ro_dir"},
        )
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000, writable=True)

        fh1 = fs.open("/shared.txt", os.O_RDWR)
        fh2 = fs.open("/shared.txt", os.O_RDWR)
        fs.write("/shared.txt", b"AA", 0, fh1)
        # fh2 immediately sees fh1's write and writes cleanly without clobbering fh1
        self.assertEqual(fs.read("/shared.txt", 10, 0, fh2), b"AA23456789")
        fs.write("/shared.txt", b"BB", 8, fh2)
        fs.flush("/shared.txt", fh1)
        fs.release("/shared.txt", fh1)
        fs.truncate("/shared.txt", 6)
        fs.release("/shared.txt", fh2)
        self.assertEqual(fs.read("/shared.txt", 20, 0, 0), b"AA2345")

        # 2. FUSE3 path=None on open-unlinked handles
        fh3 = fs.create("/ghost.txt", 0o644)
        fs.write("/ghost.txt", b"spooky", 0, fh3)
        fs.unlink("/ghost.txt")
        self.assertEqual(fs.getattr(None, fh3)["st_size"], 6)
        self.assertEqual(fs.read(None, 10, 0, fh3), b"spooky")
        self.assertEqual(fs.write(None, b"!", 6, fh3), 1)
        self.assertEqual(fs.read(None, 10, 0, fh3), b"spooky!")
        fs.release(None, fh3)

        # 3. Parent read_only directory enforcement + mkdir under file -> ENOTDIR + rename into self -> EINVAL
        for op in (
            lambda: fs.create("/ro_dir/new.txt", 0o644),
            lambda: fs.mkdir("/ro_dir/sub", 0o755),
            lambda: fs.unlink("/ro_dir/item.txt"),
            lambda: fs.rename("/file.txt", "/ro_dir/moved.txt"),
            lambda: fs.rename("/ro_dir/item.txt", "/moved.txt"),
        ):
            with self.assertRaises(mount.FuseOSError) as ctx:
                op()
            self.assertEqual(ctx.exception.errno, errno.EACCES)

        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.mkdir("/file.txt/child", 0o755)
        self.assertEqual(ctx.exception.errno, errno.ENOTDIR)

        fs.mkdir("/dirA", 0o755)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.rename("/dirA", "/dirA/child")
        self.assertEqual(ctx.exception.errno, errno.EINVAL)

        # 4. create() invalidates stale negative cache on remote 409 already_exists
        with self.assertRaises(mount.FuseOSError):
            fs.getattr("/raced.txt")  # populates negative cache
        gw._files["raced.txt"] = b"remote"
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs.create("/raced.txt", 0o644)
        self.assertEqual(ctx.exception.errno, errno.EEXIST)
        self.assertEqual(fs.getattr("/raced.txt")["st_size"], 6)

        # 5. Mid-chunk failure invalidates cache and release() does NOT retry failed flush()
        write_calls = []
        gw2 = mount.DemoGateway(files={"chunked.bin": b"old"})
        real_call = gw2.call_json

        def fail_chunk2(method, path_params=None, body=None, query=None, timeout=None):
            if method == "fs.write":
                write_calls.append(body.get("append"))
                if len(write_calls) == 2:
                    raise GatewayError(503, "dropped on chunk 2")
            return real_call(method, path_params, body, query, timeout)

        gw2.call_json = fail_chunk2
        fs2 = mount.MuseFS(
            gw_factory=lambda: gw2, cache_ttl=60.0, clock=FakeClock(), uid=1000, gid=1000, writable=True
        )
        self.assertEqual(fs2.getattr("/chunked.bin")["st_size"], 3)  # warm cache
        fhc = fs2.open("/chunked.bin", os.O_WRONLY | os.O_TRUNC)
        fs2.write("/chunked.bin", b"x" * 40000, 0, fhc)
        with self.assertRaises(mount.FuseOSError) as ctx:
            fs2.flush("/chunked.bin", fhc)
        self.assertEqual(ctx.exception.errno, errno.EIO)
        # Immediate kernel release() must not retry the failed fs.write
        fs2.release("/chunked.bin", fhc)
        self.assertEqual(write_calls, [False, True])
        # Stale cached size (3) was invalidated after chunk 0 overwrote remote to 32768
        self.assertEqual(fs2.getattr("/chunked.bin")["st_size"], 32768)


class LiveFuse3DemoMountTest(unittest.TestCase):
    @unittest.skipUnless(
        mount.FUSE is not None
        and os.path.exists("/dev/fuse")
        and shutil.which("fusermount3") is not None,
        "requires mfusepy, /dev/fuse, and fusermount3",
    )
    def test_demo_mount_list_stat_pread_erofs_and_unmount(self):
        with _workspace_tempdir("muse-fuse-smoke-") as mnt:
            res = subprocess.run(
                [sys.executable, "-m", "muse_cli", "mount", "--demo", mnt],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if res.returncode != 0:
                self.skipTest(f"fusermount3 unavailable in this environment: {res.stderr.strip()}")
            try:
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and not os.path.ismount(mnt):
                    time.sleep(0.05)
                self.assertTrue(os.path.ismount(mnt), "mountpoint did not mount within 5s")

                names = sorted(os.listdir(mnt))
                self.assertIn("AGENTS.md", names)
                self.assertIn("workspace", names)

                st = os.stat(os.path.join(mnt, "AGENTS.md"))
                self.assertTrue(stat.S_ISREG(st.st_mode))
                self.assertEqual(st.st_mtime_ns, 1793333156763 * 1_000_000)

                fd = os.open(os.path.join(mnt, "workspace", "notes.txt"), os.O_RDONLY)
                try:
                    self.assertEqual(os.pread(fd, 8, 4), b"456789ab")
                finally:
                    os.close(fd)

                with self.assertRaises(OSError) as ctx:
                    with open(os.path.join(mnt, "AGENTS.md"), "wb"):
                        pass
                self.assertEqual(ctx.exception.errno, errno.EROFS)

                um = subprocess.run(
                    [sys.executable, "-m", "muse_cli", "unmount", mnt],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                self.assertEqual(um.returncode, 0, um.stderr)
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and os.path.ismount(mnt):
                    time.sleep(0.05)
                self.assertFalse(os.path.ismount(mnt))
            finally:
                if os.path.ismount(mnt):
                    subprocess.run(["fusermount3", "-uz", mnt], check=False, timeout=5)

    @unittest.skipUnless(
        mount.FUSE is not None
        and os.path.exists("/dev/fuse")
        and shutil.which("fusermount3") is not None,
        "requires mfusepy, /dev/fuse, and fusermount3",
    )
    def test_demo_rw_mount_create_write_chunked_rename_mkdir_unlink_and_unmount(self):
        with _workspace_tempdir("muse-fuse-rw-smoke-") as mnt:
            res = subprocess.run(
                [sys.executable, "-m", "muse_cli", "mount", "--demo", "--rw", mnt],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if res.returncode != 0:
                self.skipTest(f"fusermount3 unavailable in this environment: {res.stderr.strip()}")
            try:
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and not os.path.ismount(mnt):
                    time.sleep(0.05)
                self.assertTrue(os.path.ismount(mnt), "mountpoint did not mount within 5s")

                # mkdir + >64 KiB binary write (exercises 32 KiB append chunking)
                sub = os.path.join(mnt, "rw_dir")
                os.mkdir(sub)
                big_path = os.path.join(sub, "big.bin")
                payload = bytes((i * 17) & 0xFF for i in range(75000))
                with open(big_path, "wb") as fh:
                    fh.write(payload)
                with open(big_path, "rb") as fh:
                    self.assertEqual(fh.read(), payload)

                # Random-offset pwrite + truncate + utime + chmod
                edit_path = os.path.join(sub, "edit.txt")
                with open(edit_path, "wb") as fh:
                    fh.write(b"0123456789")
                fd = os.open(edit_path, os.O_RDWR)
                try:
                    os.pwrite(fd, b"XY", 4)
                    os.ftruncate(fd, 8)
                finally:
                    os.close(fd)
                os.utime(edit_path, None)
                os.chmod(edit_path, 0o600)
                with open(edit_path, "rb") as fh:
                    self.assertEqual(fh.read(), b"0123XY67")

                # Editor-style atomic overwrite rename
                tmp_path = os.path.join(sub, ".edit.tmp")
                with open(tmp_path, "wb") as fh:
                    fh.write(b"atomic-save")
                os.replace(tmp_path, edit_path)
                with open(edit_path, "rb") as fh:
                    self.assertEqual(fh.read(), b"atomic-save")
                self.assertFalse(os.path.exists(tmp_path))

                # unlink + rmdir
                os.unlink(big_path)
                os.unlink(edit_path)
                os.rmdir(sub)
                self.assertFalse(os.path.exists(sub))

                um = subprocess.run(
                    [sys.executable, "-m", "muse_cli", "unmount", mnt],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                self.assertEqual(um.returncode, 0, um.stderr)
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and os.path.ismount(mnt):
                    time.sleep(0.05)
                self.assertFalse(os.path.ismount(mnt))
            finally:
                if os.path.ismount(mnt):
                    subprocess.run(["fusermount3", "-uz", mnt], check=False, timeout=5)


if __name__ == "__main__":
    unittest.main()
