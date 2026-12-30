"""Squid Relay V1 host hook. Worker sessions never need Relay tools."""
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import struct
import sys
import tempfile

SIGNAL = re.compile(r"\[SQUID-RELAY:(DISPATCH|RESUME|BIND):V1:([A-Za-z0-9][A-Za-z0-9._-]{0,127})\]")
MAX_FRAME = 4 << 20


class Blocked(Exception):
    pass


def prompt_text(event):
    prompt = event.get("prompt")
    if isinstance(prompt, list) and len(prompt) == 1:
        part = prompt[0]
        if isinstance(part, dict) and part.get("type") == "text":
            prompt = part.get("text")
    if not isinstance(prompt, str):
        return None
    match = SIGNAL.fullmatch(prompt)
    return (match[1], match[2]) if match else None


def host_session(event):
    if event.get("hook_event_name") != "UserPromptSubmit":
        raise Blocked()
    if event.get("agent_id") != "main" or event.get("is_steer") is not False:
        raise Blocked()
    session_id = event.get("session_id")
    project = event.get("cwd")
    host = event.get("host_id") or event.get("client_type")
    if not all(isinstance(v, str) and v for v in (session_id, project, host)):
        raise Blocked()
    if not os.path.isabs(project):
        raise Blocked()
    return {"terminal_type": "kimi-code", "host_id": host,
            "project": project, "session_id": session_id}


def state_root():
    value = os.environ.get("SQUID_RELAY_STATE_DIR")
    if not value or not os.path.isabs(value):
        raise Blocked()
    root = Path(value)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root


def digest(*values):
    h = hashlib.sha256()
    for value in values:
        h.update(value.encode("utf-8"))
        h.update(b"\0")
    return h.hexdigest()


def request_id(kind, *values):
    return "kimi-" + kind.lower() + "-" + digest(*values)[:32]


def read_exact(conn, size):
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise OSError("short gateway frame")
        data.extend(chunk)
    return bytes(data)


def gateway_call(session, kind, payload, *key):
    address = os.environ.get("SQUID_RELAY_PLUGIN_SOCKET")
    if not address or not os.path.isabs(address):
        raise Blocked()
    rid = request_id(kind, *key)
    body = json.dumps({"session": session,
                       "request": {"request_id": rid, "method": kind.lower(),
                                   "payload": payload}}, separators=(",", ":")).encode("utf-8")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.settimeout(3)
        conn.connect(address)
        conn.sendall(struct.pack(">I", len(body)) + body)
        size = struct.unpack(">I", read_exact(conn, 4))[0]
        if size < 1 or size > MAX_FRAME:
            raise OSError("invalid gateway frame")
        response = json.loads(read_exact(conn, size))
    if not isinstance(response, dict) or response.get("request_id") != rid:
        raise OSError("unrelated gateway response")
    if "error" in response:
        error = response["error"]
        if isinstance(error, dict) and isinstance(error.get("code"), str):
            raise Blocked(error["code"])
        raise OSError("invalid gateway fault")
    result = response.get("result")
    if not isinstance(result, dict):
        raise OSError("invalid gateway result")
    return result


def atomic_json(path, value):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except Exception:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def binding_path(root, session_id):
    return root / "bindings" / (digest(session_id) + ".json")


def load_binding(root, session):
    path = binding_path(root, session["session_id"])
    try:
        binding = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise Blocked()
    if not isinstance(binding, dict) or binding.get("session") != session:
        raise Blocked()
    if not isinstance(binding.get("binding_id"), str) or not binding["binding_id"]:
        raise Blocked()
    return binding


def delivery_path(root, binding_id, dispatch_id):
    return root / "deliveries" / (digest(binding_id, dispatch_id) + ".json")


def create_claim(root, binding, dispatch_id, resume):
    path = delivery_path(root, binding["binding_id"], dispatch_id)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    claim = {"binding_id": binding["binding_id"], "dispatch_id": dispatch_id,
             "session_id": binding["session"]["session_id"], "resume": resume,
             "state": "accepting"}
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(claim, stream, separators=(",", ":"))
        stream.flush()
        os.fsync(stream.fileno())
    return path, claim


def report(session, delivery, kind):
    try:
        gateway_call(session, "report", {"binding_id": delivery["binding_id"],
                                         "dispatch_id": delivery["dispatch_id"], "kind": kind},
                     delivery["binding_id"], delivery["dispatch_id"], kind)
    except Exception:
        pass


def bind(root, session, code):
    result = gateway_call(session, "bind", {"session": session, "code": code},
                          session["session_id"], code)
    binding = result
    if binding.get("session") != session or not isinstance(binding.get("binding_id"), str) or not binding["binding_id"]:
        raise Blocked()
    atomic_json(binding_path(root, session["session_id"]), binding)


def material_context(material):
    if not isinstance(material, dict):
        raise Blocked()
    revision = [material.get(k) for k in ("task_id", "round_id", "version")]
    body = material.get("body")
    if not all(isinstance(v, str) and v for v in revision + [body]):
        raise Blocked()
    refs = material.get("attachment_refs", [])
    if not isinstance(refs, list) or not all(isinstance(v, str) and v for v in refs):
        raise Blocked()
    if refs:
        body += "\n\n固定版本附件引用：\n" + "\n".join("- " + ref for ref in refs)
    return body


def dispatch(root, session, dispatch_id, resume):
    binding = load_binding(root, session)
    delivery = {"binding_id": binding["binding_id"], "dispatch_id": dispatch_id}
    try:
        path, claim = create_claim(root, binding, dispatch_id, resume)
    except FileExistsError:
        raise Blocked()
    except OSError:
        raise Blocked()
    try:
        accepted = gateway_call(session, "accept", delivery, binding["binding_id"], dispatch_id)
    except Exception:
        report(session, delivery, "accept_blocked")
        raise
    try:
        if accepted.get("binding_id") != binding["binding_id"] or accepted.get("dispatch_id") != dispatch_id:
            raise Blocked()
        if accepted.get("resume") is not resume:
            raise Blocked()
        context = None
        if resume:
            if "material" in accepted:
                raise Blocked()
        else:
            context = material_context(accepted.get("material"))
        claim["state"] = "released"
        atomic_json(path, claim)
        if context is not None:
            sys.stdout.write(json.dumps({"hookSpecificOutput": {"additionalContext": context}},
                                        ensure_ascii=False, separators=(",", ":")) + "\n")
            sys.stdout.flush()
    except Exception:
        report(session, delivery, "injection_blocked")
        raise


def run(event):
    if not isinstance(event, dict):
        return 0
    selected = prompt_text(event)
    if selected is None:
        return 0
    kind, identifier = selected
    session = host_session(event)
    root = state_root()
    if kind == "BIND":
        bind(root, session, identifier)
        return 2
    dispatch(root, session, identifier, kind == "RESUME")
    return 0


if __name__ == "__main__":
    try:
        code = run(json.load(sys.stdin.buffer))
    except Exception:
        code = 2
    if code == 2:
        sys.stderr.write("Squid Relay signal handled without a model call\n")
    raise SystemExit(code)
