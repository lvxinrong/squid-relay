"""RL-106 plugin process tests with a private Unix-socket Gateway fixture."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import unittest

PLUGIN = Path(__file__).resolve().parents[1]
MANIFEST = json.loads((PLUGIN / "kimi.plugin.json").read_text())
HOOK = next(h for h in MANIFEST["hooks"] if h["command"].endswith("./hooks/entry.py"))


def read_exact(conn, size):
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise OSError("short request")
        data.extend(chunk)
    return bytes(data)


class GatewayFixture:
    def __init__(self):
        self.directory = tempfile.mkdtemp(prefix="rl106-", dir="/tmp")
        self.path = os.path.join(self.directory, "g.sock")
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(self.path)
        os.chmod(self.path, 0o600)
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.drop_accept = False
        self.missing_material = False
        self.accepts = []
        self.reports = []
        self.sessions = []
        self.errors = []
        self.stopping = False
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def close(self):
        self.stopping = True
        self.listener.close()
        self.thread.join(timeout=2)
        shutil.rmtree(self.directory, ignore_errors=True)

    def serve(self):
        while not self.stopping:
            try:
                conn, _ = self.listener.accept()
            except (socket.timeout, OSError):
                continue
            try:
                with conn:
                    size = struct.unpack(">I", read_exact(conn, 4))[0]
                    frame = json.loads(read_exact(conn, size))
                    if set(frame) != {"session", "request"}:
                        raise ValueError("invalid plugin frame")
                    session = frame["session"]
                    request = frame["request"]
                    self.sessions.append(session)
                    method = request["method"]
                    payload = request["payload"]
                    if method == "bind":
                        if payload["session"] != session:
                            raise ValueError("bind session mismatch")
                        result = {"binding_id": "B1", "session": session}
                    elif method == "accept":
                        self.accepts.append(payload)
                        result = dict(payload)
                        if payload["dispatch_id"] == "D2":
                            result["resume"] = True
                        else:
                            result["resume"] = False
                            if not self.missing_material:
                                result["material"] = {"task_id": "T1", "round_id": "R1",
                                                      "version": "v1", "body": "TASK-MARKER"}
                        if self.drop_accept:
                            continue
                    elif method == "report":
                        self.reports.append(payload)
                        result = {}
                    else:
                        result = {}
                    body = json.dumps({"request_id": request["request_id"], "result": result}).encode()
                    conn.sendall(struct.pack(">I", len(body)) + body)
            except Exception as error:
                if not self.stopping:
                    self.errors.append(error)


class RelayHookTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = os.path.join(self.temp.name, "state")
        self.gateway = GatewayFixture()
        self.addCleanup(self.gateway.close)
        self.starts = 0
        self.bare_starts = 0
        self.session = {"terminal_type": "kimi-code", "host_id": "fixture-host",
                        "project": "/tmp/project", "session_id": "session_a"}

    def run_hook(self, signal, session_id="session_a"):
        session = dict(self.session, session_id=session_id)
        event = {"hook_event_name": "UserPromptSubmit", "agent_id": "main",
                 "is_steer": False, "session_id": session["session_id"],
                 "host_id": session["host_id"], "client_type": "fixture",
                 "cwd": session["project"], "prompt": signal}
        env = {"HOME": self.state, "PATH": "/usr/bin:/bin",
               "SQUID_RELAY_PLUGIN_SOCKET": self.gateway.path,
               "SQUID_RELAY_STATE_DIR": self.state}
        return subprocess.run(HOOK["command"], shell=True, cwd=PLUGIN, env=env,
                              input=json.dumps(event), text=True, capture_output=True,
                              timeout=HOOK["timeout"] + 2)

    def host_round(self, signal, session_id="session_a"):
        result = self.run_hook(signal, session_id)
        if result.returncode == 0:
            self.starts += 1
            if not result.stdout:
                self.bare_starts += 1
        return result

    def bind(self):
        result = self.host_round("[SQUID-RELAY:BIND:V1:CODE1]")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")

    def test_bound_a_only_and_same_id_reentry(self):
        self.bind()
        signal = "[SQUID-RELAY:DISPATCH:V1:D1]"
        first = self.host_round(signal)
        self.assertEqual(first.returncode, 0)
        context = json.loads(first.stdout)["hookSpecificOutput"]["additionalContext"]
        self.assertEqual(context, "TASK-MARKER")
        for session_id in ("session_a", "session_b"):
            duplicate = self.host_round(signal, session_id)
            self.assertEqual(duplicate.returncode, 2)
            self.assertEqual(duplicate.stdout, "")
        self.assertEqual((self.starts, self.bare_starts), (1, 0))
        self.assertEqual(len(self.gateway.accepts), 1)
        self.assertTrue(self.gateway.sessions)
        self.assertTrue(all(session == self.session for session in self.gateway.sessions))

    def test_accept_response_lost_never_reaccepts_or_starts(self):
        self.bind()
        self.gateway.drop_accept = True
        signal = "[SQUID-RELAY:DISPATCH:V1:D5]"
        lost = self.host_round(signal)
        self.assertEqual(lost.returncode, 2)
        self.assertEqual(lost.stdout, "")
        self.assertEqual(len(self.gateway.accepts), 1)
        self.gateway.drop_accept = False
        duplicate = self.host_round(signal)
        self.assertEqual(duplicate.returncode, 2)
        self.assertEqual(len(self.gateway.accepts), 1)
        self.assertEqual((self.starts, self.bare_starts), (0, 0))
        digest = hashlib.sha256(b"B1\0D5\0").hexdigest()
        claim = json.loads(Path(self.state, "deliveries", digest + ".json").read_text())
        self.assertEqual(claim["state"], "accepting")

    def test_missing_material_and_hook_failure_block(self):
        for failure in ("missing", "internal"):
            with self.subTest(failure=failure):
                self.setUp()
                self.bind()
                self.gateway.missing_material = failure == "missing"
                if failure == "internal":
                    digest = hashlib.sha256(b"B1\0D3\0").hexdigest()
                    Path(self.state, "deliveries", digest + ".json").mkdir(parents=True)
                result = self.host_round("[SQUID-RELAY:DISPATCH:V1:D3]")
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, "")
                self.assertEqual((self.starts, self.bare_starts), (0, 0))
                self.assertFalse(self.gateway.errors)

    def test_resume_has_no_material_context(self):
        self.bind()
        result = self.host_round("[SQUID-RELAY:RESUME:V1:D2]")
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertNotIn("TASK-MARKER", result.stdout)
        self.assertEqual((self.starts, self.bare_starts), (1, 1))
        self.assertEqual(self.gateway.accepts[0]["dispatch_id"], "D2")

    def tearDown(self):
        self.assertFalse(self.gateway.errors, self.gateway.errors)


if __name__ == "__main__":
    unittest.main()
