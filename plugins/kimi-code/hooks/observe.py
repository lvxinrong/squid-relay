"""Kimi Code P2. Observe host events without sending anything back to the model."""
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

PROBES = Path("plugins/kimi-code/probes")
LABELS = ("A1", "B1", "A2")


def field(data, key):
    value = data.get(key)
    return value if isinstance(value, str) and 0 < len(value) <= 256 else None


def probe_label(root, args):
    # Only classify the three fixture paths. Never persist tool inputs.
    if isinstance(args, dict) and isinstance(args.get("path"), str):
        path = os.path.normpath(root / args["path"])
        for label in LABELS:
            if path == str(root / PROBES / (label + ".txt")):
                return label
    return None


def observe(data):
    if not isinstance(data, dict):
        return
    event = data.get("hook_event_name")
    cwd = data.get("cwd")
    if event not in ("SessionStart", "PreToolUse") or not isinstance(cwd, str):
        return
    # Plugin hooks run with the plugin as process cwd. Only use the host's cwd.
    root = Path(cwd)
    if not root.is_absolute() or root.name != "squid-relay" or not (root / PROBES / "A1.txt").is_file():
        return

    row = {
        "time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "event": event,
        "workspace": hashlib.sha256(os.fsencode(root)).hexdigest()[:16],
        "session_id": field(data, "session_id"),
    }
    if event == "SessionStart":
        row["source"] = field(data, "source")
    else:
        row["agent_id"] = field(data, "agent_id")
        row["tool"] = field(data, "tool_name")
        row["probe"] = probe_label(root, data.get("tool_input")) if row["tool"] == "Read" else None

    directory = Path.home() / ".squid-relay" / "probes"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    line = (json.dumps(row, ensure_ascii=True) + "\n").encode("ascii")
    # One append per event so independent hook processes can share a local log.
    flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(directory / "kimi-p2.jsonl", flags, 0o600)
    try:
        os.write(fd, line)
    finally:
        os.close(fd)


if __name__ == "__main__":
    try:
        observe(json.load(sys.stdin.buffer))
    except (OSError, ValueError, RecursionError):
        # Diagnostic only. No hook decisions or input changes, even on failure.
        pass
