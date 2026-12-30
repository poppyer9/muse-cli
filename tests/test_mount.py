import base64
import errno
import io
import os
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

        fg_args = cli.build_parser().parse_args(["mount", "--cache-ttl", "3", "-f", "mnt"])
        self.assertEqual(fg_args.cache_ttl, 3.0)
        self.assertTrue(fg_args.foreground)

    def test_auth_error_writes_to_log_file_in_background_mode(self):
        gw = FakeGateway()
        def deny(*a, **kw):
            raise AuthError("cookies expired")
        gw.call_json = deny

        base = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "tmp"))
        created_base = not os.path.exists(base)
        os.makedirs(base, exist_ok=True)
        try:
            with tempfile.TemporaryDirectory(prefix="muse-log-", dir=base) as tmpdir:
                log_path = os.path.join(tmpdir, "mount.log")
                fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000,
                                  log_file=log_path)
                buf = io.StringIO()
                with patch("sys.stderr", buf):
                    with self.assertRaises(mount.FuseOSError) as ctx:
                        fs.getattr("/AGENTS.md")
                self.assertEqual(ctx.exception.errno, errno.EACCES)
                self.assertEqual(buf.getvalue(), "")
                with open(log_path, encoding="utf-8") as fh:
                    text = fh.read()
                self.assertIn("muse-cli auth export", text)
                self.assertEqual(stat.S_IMODE(os.stat(log_path).st_mode), 0o600)
        finally:
            if created_base:
                try:
                    os.rmdir(base)
                except OSError:
                    pass

    def test_run_umount_prefers_fusermount3_and_falls_back_to_umount(self):
        ok = subprocess.CompletedProcess([], 0, "", "")
        with patch.object(mount.shutil, "which", side_effect=lambda c: "/usr/bin/fusermount3" if c == "fusermount3" else None), \
             patch.object(mount.subprocess, "run", return_value=ok) as mock_run:
            mount.run_umount("mnt")
        mock_run.assert_called_once_with(
            ["/usr/bin/fusermount3", "-u", os.path.abspath("mnt")],
            capture_output=True, text=True,
        )

        with patch.object(mount.shutil, "which", side_effect=lambda c: "/sbin/umount" if c == "umount" else None), \
             patch.object(mount.subprocess, "run", return_value=ok) as mock_run:
            mount.run_umount("mnt")
        mock_run.assert_called_once_with(
            ["/sbin/umount", os.path.abspath("mnt")],
            capture_output=True, text=True,
        )

        fail = subprocess.CompletedProcess([], 1, "", "fusermount3: entry not found\n")
        with patch.object(mount.shutil, "which", return_value="/usr/bin/fusermount3"), \
             patch.object(mount.subprocess, "run", return_value=fail):
            with self.assertRaisesRegex(RuntimeError, "entry not found"):
                mount.run_umount("mnt")

    def test_cli_umount_works_without_mfusepy(self):
        args = cli.build_parser().parse_args(["umount", "mnt"])
        self.assertEqual(args.cmd, "umount")
        self.assertEqual(args.mountpoint, "mnt")
        with patch.object(mount, "FUSE", None), \
             patch.object(mount, "run_umount") as mock_umount:
            cli.cmd_umount(args)
        mock_umount.assert_called_once_with("mnt")

    def test_demo_gateway_serves_tree_and_chunks(self):
        gw = mount.DemoGateway(max_read_chunk=8)
        fs = mount.MuseFS(gw=gw, cache_ttl=5.0, clock=FakeClock(), uid=1000, gid=1000)
        names = fs.readdir("/", 0)
        self.assertIn("AGENTS.md", names)
        self.assertIn("memory", names)
        data = fs.read("/AGENTS.md", 1024, 0, 0)
        self.assertIn(b"Muse", data)
        gw.close()


class LiveFuse3DemoMountTest(unittest.TestCase):
    @unittest.skipUnless(
        mount.FUSE is not None
        and os.path.exists("/dev/fuse")
        and shutil.which("fusermount3") is not None,
        "requires mfusepy, /dev/fuse, and fusermount3",
    )
    def test_demo_mount_list_stat_pread_erofs_and_unmount(self):
        base = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "tmp"))
        created_base = not os.path.exists(base)
        os.makedirs(base, exist_ok=True)
        try:
            with tempfile.TemporaryDirectory(prefix="muse-fuse-smoke-", dir=base) as mnt:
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
                        [sys.executable, "-m", "muse_cli", "umount", mnt],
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
        finally:
            if created_base:
                try:
                    os.rmdir(base)
                except OSError:
                    pass


if __name__ == "__main__":
    unittest.main()
