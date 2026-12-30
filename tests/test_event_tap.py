import json
import os
import stat
import tempfile
import threading
import unittest
from pathlib import Path

from muse_cli import acp, event_tap


class FakeSubGW:
    def __init__(self, records=None):
        self.records = records or []
        self.calls = []
        self.closed = threading.Event()

    def subscribe_raw(self, method, path_params=None, body=None, query=None,
                      max_records=100, idle_timeout=10, overall_timeout=120,
                      on_record=None):
        self.calls.append((method, body))
        for rec in self.records:
            if on_record:
                on_record(json.dumps(rec).encode("utf-8"))
        self.closed.wait(timeout=2.0)
        return []

    def close(self):
        self.closed.set()


class EventTapTest(unittest.TestCase):
    def test_resolve_log_path_supports_default_off_and_custom_path(self):
        self.assertEqual(event_tap.resolve_log_path("", "/cfg"), "/cfg/acp-events.jsonl")
        self.assertEqual(event_tap.resolve_log_path("1", "/cfg"), "/cfg/acp-events.jsonl")
        self.assertIsNone(event_tap.resolve_log_path("0", "/cfg"))
        self.assertIsNone(event_tap.resolve_log_path("false", "/cfg"))
        self.assertEqual(event_tap.resolve_log_path("/tmp/custom.jsonl", "/cfg"), "/tmp/custom.jsonl")

    def test_compact_payload_trims_recent_approvals_only(self):
        src = {
            "event": "approvals.snapshot",
            "payload": {
                "pending_approvals": [{"approval_id": "p1"}],
                "recent_approvals": [{"approval_id": "r1"}, {"approval_id": "r2"}],
            },
        }
        out = event_tap.compact_payload("chat.subscribe", src)
        self.assertEqual(out["payload"]["pending_approvals"], [{"approval_id": "p1"}])
        self.assertEqual(out["payload"]["recent_approvals_count"], 2)
        self.assertNotIn("recent_approvals", out["payload"])
        # Original dict is untouched.
        self.assertEqual(len(src["payload"]["recent_approvals"]), 2)

    def test_tap_writes_0600_jsonl_switches_chat_session_and_rotates(self):
        with tempfile.TemporaryDirectory(dir=os.getcwd()) as tmp:
            log_path = Path(tmp) / "acp-events.jsonl"
            gws = []

            def connect(cfg):
                gw = FakeSubGW(records=[{
                    "event": "agent.status",
                    "payload": {"activity_code": "online"},
                }])
                gws.append(gw)
                return gw

            tap = event_tap.EventTap(str(log_path), lambda: {"node_id": "n"}, connect_fn=connect, max_bytes=400)
            tap.start()
            # Wait briefly for initial connect writes.
            for _ in range(40):
                if log_path.exists() and len(gws) >= 3:
                    break
                threading.Event().wait(0.02)
            tap.watch_session("side-42")
            for _ in range(40):
                if len(gws) >= 4:
                    break
                threading.Event().wait(0.02)
            tap.close()

            self.assertTrue(log_path.exists())
            self.assertEqual(stat.S_IMODE(log_path.stat().st_mode), 0o600)
            all_lines = []
            for p in (Path(str(log_path) + ".1"), log_path):
                if p.exists():
                    all_lines.extend(json.loads(line) for line in p.read_text(encoding="utf-8").splitlines() if line.strip())
            sources = {row["source"] for row in all_lines}
            self.assertEqual(sources, {"activity.subscribe", "computer.subscribe", "chat.subscribe"})
            chat_sessions = {row["session"] for row in all_lines if row["source"] == "chat.subscribe"}
            self.assertIn("main", chat_sessions)
            self.assertIn("side-42", chat_sessions)
            self.assertTrue((Path(str(log_path) + ".1")).exists())

    def test_server_starts_tap_lazily_and_follows_session(self):
        events = []

        class FakeTap:
            def start(self):
                events.append(("start",))

            def watch_session(self, sid):
                events.append(("watch", sid))

            def close(self):
                events.append(("close",))

        class MiniGW:
            def call_json(self, method, path_params=None, body=None, query=None, timeout=None):
                return {"chat_events": []}

            def close(self):
                pass

        tap = FakeTap()
        srv = acp.Server(lambda m: None, connect=lambda cfg: MiniGW(), cfg={"node_id": "t"}, tap=tap)
        # initialize must NOT start the tap.
        srv.handle_line(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}))
        self.assertEqual(events, [])
        srv.handle_line(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "session/load", "params": {"sessionId": "s1"}}))
        self.assertEqual(events, [("start",), ("watch", "s1")])
        srv.close()
        self.assertEqual(events[-1], ("close",))


if __name__ == "__main__":
    unittest.main()
