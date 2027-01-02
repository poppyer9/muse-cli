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
        self.emitted = threading.Event()
        self.closed = threading.Event()

    def subscribe_raw(self, method, path_params=None, body=None, query=None,
                      max_records=100, idle_timeout=10, overall_timeout=120,
                      on_record=None):
        self.calls.append((method, body))
        for rec in self.records:
            if on_record:
                on_record(json.dumps(rec).encode("utf-8"))
        self.emitted.set()
        self.closed.wait(timeout=2.0)
        return []

    def close(self):
        self.closed.set()


class EventTapTest(unittest.TestCase):
    def test_resolve_log_path_supports_default_off_and_custom_path(self):
        self.assertIsNone(event_tap.resolve_log_path("", "/cfg"))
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

            tap = event_tap.EventTap(str(log_path), lambda: {"node_id": "n"}, connect_fn=connect, max_bytes=800)
            tap.start()
            for _ in range(100):
                if len(gws) >= 3 and all(g.emitted.is_set() for g in gws[:3]):
                    break
                threading.Event().wait(0.01)
            tap.watch_session("side-42")
            for _ in range(100):
                if len(gws) >= 4 and gws[3].emitted.is_set():
                    break
                threading.Event().wait(0.01)
            tap.close()

            self.assertTrue(log_path.exists())
            self.assertEqual(stat.S_IMODE(log_path.stat().st_mode), 0o600)
            all_lines = []
            for p in (Path(str(log_path) + ".1"), log_path):
                if p.exists():
                    all_lines.extend(json.loads(line) for line in p.read_text(encoding="utf-8").splitlines() if line.strip())
            sources = {row["source"] for row in all_lines}
            self.assertEqual(sources, {"activity.subscribe", "computer.subscribe", "chat.subscribe"})
            activity_bodies = [body for gw in gws for method, body in gw.calls if method == "activity.subscribe"]
            self.assertEqual(activity_bodies, [{"capabilities": list(event_tap.ACTIVITY_CAPABILITIES)}])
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
                if method == "session.start":
                    return {"session_id": "new-1"}
                return {"chat_events": []}

            def _open(self, method, path_params=None, body=None, query=None):
                return 1

            def close(self):
                pass

        tap = FakeTap()
        sent = []
        srv = acp.Server(sent.append, connect=lambda cfg: MiniGW(), cfg={"node_id": "t"}, tap=tap)
        # initialize must NOT start the tap.
        srv.handle_line(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}))
        self.assertEqual(events, [])
        srv.handle_line(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "session/load", "params": {"sessionId": "s1"}}))
        self.assertEqual(events, [("start",), ("watch", "s1")])
        srv.handle_line(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "session/new", "params": {}}))
        lazy_id = [m for m in sent if m.get("id") == 3][0]["result"]["sessionId"]
        # Lazy session/new has no VM session id yet, so the tap stays on s1 until first prompt.
        self.assertEqual(events[-1], ("watch", "s1"))
        srv.handle_line(json.dumps({
            "jsonrpc": "2.0", "id": 4, "method": "session/prompt",
            "params": {"sessionId": lazy_id, "prompt": [{"type": "text", "text": "hi"}]},
        }))
        self.assertEqual(events[-1], ("watch", "new-1"))
        srv.handle_line(json.dumps({
            "jsonrpc": "2.0", "id": 5, "method": "session/prompt",
            "params": {"sessionId": "main", "prompt": [{"type": "text", "text": "hi"}]},
        }))
        self.assertEqual(events[-1], ("watch", None))
        srv.close()
        self.assertEqual(events[-1], ("close",))


if __name__ == "__main__":
    unittest.main()
