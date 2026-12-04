"""`deadturn-t3-exec`: deliver one deadturn action into T3 Code with `t3 thread send <thread> -`.

deadturn's `[exec] command` runs this once per action, with the action JSON on stdin. `retry`, `continue` and
`resend` go to the action's session (a T3 thread id). `notify` goes to `--notify-thread`, or fails without it.
Exit status is the `t3` exit status, which deadturn records as the action result.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from typing import Any

from .adapter import DEFAULT_DB, T_ITEMS, _json

DEFAULT_TEXT = {
    "retry": "Your last run stopped with an error ({cls}). Continue from where you left off.",
    "continue": "You stopped without a completion marker. Continue.",
    "resend": "Your last message was refused while background work ran. That work has finished; act on it now.",
    "notify": "deadturn {kind} in thread {session}: {detail}",
}


def refused_text(db: str, run: str) -> str | None:
    """The user message of a refused run, read-only, for a faithful `resend`."""
    try:
        c = sqlite3.connect(f"file:{os.path.expanduser(db)}?mode=ro", uri=True, timeout=2.0)
    except sqlite3.Error:
        return None
    try:
        row = c.execute(f"SELECT payload_json FROM {T_ITEMS} WHERE run_id = ? AND type = 'user_message' "
                        "ORDER BY ordinal LIMIT 1", (run,)).fetchone()
    except sqlite3.Error:
        return None
    finally:
        c.close()
    text = _json(row[0]).get("text") if row else None
    return text if isinstance(text, str) and text.strip() else None


def message(act: dict[str, Any], db: str) -> str:
    if isinstance(act.get("message"), str):  # an [exec] <type>_text template, already rendered by deadturn
        return act["message"]
    if act["type"] == "resend" and isinstance(act.get("ref"), str):
        text = refused_text(db, act["ref"])
        if text:
            return text
    try:
        return DEFAULT_TEXT[act["type"]].format_map({k: v for k, v in act.items()})
    except (KeyError, ValueError, IndexError):
        return DEFAULT_TEXT[act["type"]]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="deadturn-t3-exec", description=__doc__.splitlines()[0])
    ap.add_argument("--notify-thread", help="T3 thread id that receives notify actions")
    ap.add_argument("--db", default=DEFAULT_DB, help="T3 state database, read for resend text")
    ap.add_argument("--t3", default="t3", help="the t3 executable")
    args = ap.parse_args(argv)
    try:
        act = json.loads(sys.stdin.read())
        kind = act["type"]
    except (ValueError, KeyError, TypeError):
        print("deadturn-t3-exec: stdin is not a deadturn action", file=sys.stderr)
        return 2
    if kind not in DEFAULT_TEXT:
        print(f"deadturn-t3-exec: unknown action type {kind!r}", file=sys.stderr)
        return 2
    thread = args.notify_thread if kind == "notify" else act.get("session")
    if not thread:
        print(f"deadturn-t3-exec: no thread for {kind} (set --notify-thread)", file=sys.stderr)
        return 1
    try:
        return subprocess.run([args.t3, "thread", "send", thread, "-"], input=message(act, args.db).encode(),
                              timeout=25).returncode
    except (OSError, subprocess.TimeoutExpired) as e:
        print(f"deadturn-t3-exec: {type(e).__name__}: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
