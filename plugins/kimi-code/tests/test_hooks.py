"""Run from the plugin directory with /usr/bin/python3 -B tests/test_hooks.py."""
import json
import os
import stat
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

PLUGIN = Path(__file__).resolve().parents[1]
MANIFEST = json.loads((PLUGIN / "tests/p2.plugin.json").read_text())
HOOKS = {hook["event"]: hook for hook in MANIFEST["hooks"]}


class HookTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.log = self.home / ".squid-relay/probes/kimi-p2.jsonl"
        self.root = self.home / "test workspace/squid-relay"
        fixtures = self.root / "plugins/kimi-code/probes"
        fixtures.mkdir(parents=True)
        for label in ("A1", "B1", "A2"):
            self.assertTrue((PLUGIN / "probes" / (label + ".txt")).is_file())
            (fixtures / (label + ".txt")).touch()

    def run_hook(self, event, **fields):
        payload = {"hook_event_name": event, "cwd": str(self.root),
                   "session_title": "PRIVATE", **fields}
        hook = HOOKS[event]
        p = subprocess.run(hook["command"], shell=True, cwd=PLUGIN,
                           env={"HOME": str(self.home), "PATH": "/usr/bin:/bin"},
                           timeout=hook["timeout"], text=True,
                           input=json.dumps(payload), capture_output=True, check=True)
        self.assertEqual((p.stdout, p.stderr), ("", ""))

    def read_probe(self, label):
        path = Path("plugins/kimi-code/probes") / (label + ".txt")
        if label == "B1":
            path = self.root / path
        self.run_hook("PreToolUse", session_id="session_" + label[0],
                      agent_id="main", tool_name="Read",
                      tool_input={"path": str(path), "session_id": "PRIVATE"})

    def rows(self):
        text = self.log.read_text()
        self.assertNotIn("PRIVATE", text)
        self.assertNotIn(str(self.root), text)
        self.assertEqual(stat.S_IMODE(self.log.stat().st_mode), 0o600)
        return [json.loads(line) for line in text.splitlines()]

    def test_handoff(self):
        self.assertEqual(set(HOOKS), {"SessionStart", "PreToolUse"})
        for who in ("A", "B"):
            self.run_hook("SessionStart", session_id="session_" + who, source="startup")
            self.read_probe(who + "1")
        self.read_probe("A2")
        rows = self.rows()
        self.assertEqual(len({r["workspace"] for r in rows}), 1)
        self.assertEqual([r["session_id"] for r in rows],
                         ["session_" + who for who in "AABBA"])
        self.assertEqual([r.get("probe") for r in rows], [None, "A1", None, "B1", "A2"])

    def test_scope_and_missing_id(self):
        self.run_hook("SessionStart", cwd=str(self.home))
        self.run_hook("PreToolUse", cwd="")
        self.assertFalse(self.log.exists())
        self.run_hook("PreToolUse", tool_name="Read", tool_input={"path": "PRIVATE"})
        row, = self.rows()
        self.assertIsNone(row["session_id"])
        self.assertIsNone(row["probe"])

    def test_concurrent_writes(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(self.read_probe, ["A1", "B1"] * 5))
        rows = self.rows()
        self.assertEqual(len(rows), 10)
        for r in rows:
            self.assertEqual(r["session_id"], "session_" + r["probe"][0])

    def test_log_unavailable(self):
        self.log.parent.mkdir(parents=True)
        self.log.mkdir()
        self.run_hook("SessionStart", source="resume", session_id="session_A")


if __name__ == "__main__":
    unittest.main()
