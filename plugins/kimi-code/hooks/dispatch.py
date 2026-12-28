"""One-shot Kimi P3 probe. Only the host-supplied session may claim the task."""
import json
import os
from pathlib import Path
import re
import sys
import time

SIGNAL = re.compile(r"\[SQUID-RELAY:DISPATCH:(P3-[0-9a-f]{16})\]")


def dispatch(event):
    if not isinstance(event, dict) or event.get("hook_event_name") != "UserPromptSubmit":
        return
    if event.get("agent_id") != "main" or event.get("is_steer") is not False:
        return
    prompt = event.get("prompt")
    if isinstance(prompt, list) and len(prompt) == 1:
        part = prompt[0]
        if isinstance(part, dict) and part.get("type") == "text":
            prompt = part.get("text")
    match = SIGNAL.fullmatch(prompt) if isinstance(prompt, str) else None
    if not match:
        return

    session = event.get("session_id")
    cwd = event.get("cwd")
    if not isinstance(session, str) or not session or not isinstance(cwd, str) or not os.path.isabs(cwd):
        return
    task_id = match[1]
    folder = Path.home() / ".squid-relay/probes/kimi-p3" / task_id
    board = json.loads((folder / "board.json").read_text(encoding="utf-8"))
    if not isinstance(board, dict) or board.get("id") != task_id:
        return
    if board.get("session_id") != session or board.get("cwd") != cwd:
        return
    until = board.get("expires_ms")
    now = time.time_ns() // 1_000_000
    if type(until) is not int or now >= until:
        return
    task = board.get("task")
    if not isinstance(task, str) or not task.strip() or len(task) > 2048:
        return

    # One local claim per dispatch, including concurrent duplicates. This does
    # not prove Kimi accepted the context or that the model completed the task.
    fd = os.open(folder / "claimed.json", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump({"id": task_id, "event": "UserPromptSubmit", "claimed_ms": now}, f)
    print(json.dumps({"hookSpecificOutput": {"additionalContext": task}}))


if __name__ == "__main__":
    try:
        dispatch(json.load(sys.stdin.buffer))
    except (OSError, ValueError, RecursionError):
        # Missing / invalid / already-claimed task: no context and no chat output.
        pass
