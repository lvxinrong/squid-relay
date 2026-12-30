"""Keep the P3 probe and RL-106 V1 behind one host hook rule."""
import importlib.util
import json
from pathlib import Path
import sys


def load_local(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main(event):
    dispatch = load_local("dispatch")
    relay = load_local("relay")
    if isinstance(event, dict) and relay.prompt_text(event) is not None:
        try:
            return relay.run(event)
        except Exception:
            return 2
    try:
        dispatch.dispatch(event)
    except (OSError, ValueError, RecursionError):
        pass
    return 0


if __name__ == "__main__":
    try:
        code = main(json.load(sys.stdin.buffer))
    except Exception:
        code = 2
    if code == 2:
        sys.stderr.write("Squid Relay signal handled without a model call\n")
    raise SystemExit(code)
