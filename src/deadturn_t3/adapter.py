"""The `t3` adapter: T3 Code's state database as deadturn schema-v1 events (deadturn DESIGN 8.3).

Read-only. Session id = T3 thread id. Every event id is built from source keys (run id and step, work id and
start key), and the cursor records what was already emitted, so a re-poll of an unchanged database yields nothing.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import sqlite3
import sys
import time
from typing import Any

from deadturn.core import invalid, scrub
from deadturn.markers import DEFAULT_RULES, apply_markers

DEFAULT_DB = "~/.t3/userdata/statev2.sqlite"
SUBAGENT_MAX_AGE_S = 3 * 3600.0
RECENT_S = 600.0  # first sight of a thread: a run that finished longer ago than this is history, not news
STEPS = ("queued", "started", "refused", "ended", "failed")

T_THREADS = "orchestration_v2_projection_threads"
T_RUNS = "orchestration_v2_projection_runs"
T_ITEMS = "orchestration_v2_projection_turn_items"
T_PTHREADS = "orchestration_v2_projection_provider_threads"
T_SUBAGENTS = "orchestration_v2_projection_subagents"
T_SCHEDULED = "scheduled_tasks"

# Schema guard: every table and column read below.
REQUIRED: dict[str, tuple[str, ...]] = {
    T_THREADS: ("thread_id", "archived_at", "deleted_at", "payload_json"),
    T_RUNS: ("run_id", "thread_id", "ordinal", "status", "requested_at", "completed_at", "payload_json"),
    T_ITEMS: ("run_id", "ordinal", "type", "status", "updated_at", "payload_json"),
    T_PTHREADS: ("thread_id", "updated_at", "payload_json"),
    T_SUBAGENTS: ("subagent_id", "thread_id", "child_thread_id", "status", "started_at", "updated_at"),
    T_SCHEDULED: ("task_id", "title", "thread_id", "enabled", "next_run_at", "updated_at"),
}

# T3 run status -> phase. Unknown statuses are ignored until a known one appears.
PHASE = {
    "queued": "queued", "preparing": "queued", "starting": "queued",
    "running": "running", "waiting": "running",
    "completed": "completed", "failed": "failed",
    "interrupted": "stopped", "cancelled": "stopped", "rolled_back": "stopped",
}
ACTIVE = ("queued", "preparing", "starting", "running", "waiting")
TERMINAL = ("completed", "failed", "stopped")
BUSY = re.compile(r"still running background (agents|commands|tasks|work)|"
                  r"background (agents|commands|tasks|work) (is|are) still running", re.I)


def ts(s: Any) -> float | None:
    """ISO 8601 (T3 writes UTC with a Z) -> Unix seconds."""
    if not isinstance(s, str) or not s:
        return None
    try:
        d = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return d.timestamp()


def _json(s: Any) -> dict[str, Any]:
    try:
        d = json.loads(s) if isinstance(s, str) else None
    except ValueError:
        return {}
    return d if isinstance(d, dict) else {}


def _closed(row: sqlite3.Row | None) -> tuple[bool, str | None]:
    """(closed, timestamp): archived, deleted or settled threads are closed sessions."""
    if row is None:
        return True, None
    if row["deleted_at"] or row["archived_at"]:
        return True, row["deleted_at"] or row["archived_at"]
    p = _json(row["payload_json"])
    over = p.get("settledOverride")
    if over == "settled" or (over is None and p.get("settledAt")):
        return True, p.get("settledAt")
    return False, None


class T3Adapter:
    name = "t3"

    def __init__(self, db: str = DEFAULT_DB, threads: list[str] | None = None, markers: Any = None,
                 require_marker: bool = False, clock: Any = time.time) -> None:
        self.db = os.path.expanduser(db)
        self.threads = threads
        self.markers = markers
        self.require_marker = require_marker
        self.clock = clock

    # -- source ---------------------------------------------------------------------------------------------

    def _open(self) -> sqlite3.Connection:
        c = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True, timeout=2.0)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA busy_timeout = 2000")
        return c

    @staticmethod
    def missing(c: sqlite3.Connection) -> list[str]:
        out = []
        for table, cols in REQUIRED.items():
            have = {r[1] for r in c.execute(f'PRAGMA table_info("{table}")')}
            if not have:
                out.append(table)
                continue
            out += [f"{table}.{col}" for col in cols if col not in have]
        return out

    # -- poll -----------------------------------------------------------------------------------------------

    def poll(self, cursor: Any) -> tuple[list[dict[str, Any]], Any]:
        cur = cursor if isinstance(cursor, dict) and isinstance(cursor.get("threads"), dict) else {"threads": {}}
        try:
            c = self._open()
        except sqlite3.Error as e:
            print(f"deadturn-t3: cannot open {self.db}: {e}; no events", file=sys.stderr)
            return [], cursor
        try:
            miss = self.missing(c)
            if miss:
                print(f"deadturn-t3: schema mismatch, missing {', '.join(miss)}; no events", file=sys.stderr)
                return [], cursor
            evs, out = self._poll(c, cur)
            good = []
            for e in map(scrub, evs):  # a cut emoji in an error text becomes U+FFFD; the death is kept (C5a)
                why = invalid(e)
                if why is None:
                    good.append(e)
                else:
                    print(f"deadturn-t3: dropped {e.get('eid')}: {why}", file=sys.stderr)
            return good, out
        finally:
            c.close()

    def _poll(self, c: sqlite3.Connection, cur: dict[str, Any]) -> tuple[list[dict[str, Any]], Any]:
        now = float(self.clock())
        seen: dict[str, Any] = cur["threads"]
        rows = {r["thread_id"]: r for r in c.execute(
            f"SELECT thread_id, archived_at, deleted_at, payload_json FROM {T_THREADS}")}
        if self.threads is not None:
            watch = list(self.threads)
        else:
            watch = [tid for tid, r in rows.items() if not r["archived_at"] and not r["deleted_at"]]
        kids: dict[str, list[str]] = {}
        for child, r in rows.items():
            parent = (_json(r["payload_json"]).get("lineage") or {}).get("parentThreadId")
            if isinstance(parent, str) and not r["archived_at"] and not r["deleted_at"]:
                kids.setdefault(parent, []).append(child)
        evs: list[dict[str, Any]] = []
        out: dict[str, Any] = {}
        for tid in sorted(set(watch) | set(seen)):
            closed, at = _closed(rows.get(tid))
            prev = seen.get(tid)
            if closed:
                if prev is not None and not prev.get("closed"):
                    t = ts(at) or now
                    evs.append(self._ev(tid, f"t3|{tid}|closed", t, "session_closed", reason="closed in T3"))
                if prev is not None:
                    out[tid] = {"closed": True}
                continue
            st = {"runs": {}, "work": {}} if prev is None or prev.get("closed") else prev
            runs, e1 = self._runs(c, tid, st.get("runs", {}))
            work, e2 = self._work(c, tid, kids.get(tid, []), st.get("work", {}), now)
            evs += e2 + e1  # work first: a turn end must see the task it left running (and the work that ended)
            out[tid] = {"runs": runs, "work": work}
        return evs, {"threads": out}

    @staticmethod
    def _ev(session: str, eid: str, t: float, kind: str, **fields: Any) -> dict[str, Any]:
        return {"v": 1, "eid": eid, "t": t, "kind": kind, "session": session, **fields}

    # -- runs -----------------------------------------------------------------------------------------------

    def _runs(self, c: sqlite3.Connection, tid: str, prev: dict[str, Any]) -> tuple[dict[str, Any], list]:
        top = c.execute(f"SELECT max(ordinal) FROM {T_RUNS} WHERE thread_id = ?", (tid,)).fetchone()[0]
        if top is None:
            return {}, []
        if prev:
            open_ = [r["o"] for r in prev.values() if not r["fin"]]
            floor = min(open_ + [max(r["o"] for r in prev.values()) + 1, top])
        else:
            # first sight of a thread: its newest run, and any older run still unfinished (a queued run is
            # usually queued behind a running one)
            act = c.execute(f"SELECT min(ordinal) FROM {T_RUNS} WHERE thread_id = ? AND status IN "
                            f"({','.join('?' * len(ACTIVE))})", (tid, *ACTIVE)).fetchone()[0]
            floor = min(top, act) if act is not None else top
        evs: list[dict[str, Any]] = []
        out: dict[str, Any] = {}
        for r in c.execute(f"SELECT run_id, ordinal, status, requested_at, completed_at, payload_json FROM {T_RUNS} "
                           "WHERE thread_id = ? AND ordinal >= ? ORDER BY ordinal", (tid, floor)):
            rid = r["run_id"]
            done = list(prev.get(rid, {}).get("done", []))
            phase = PHASE.get(r["status"])
            last = prev.get(rid, {}).get("p")
            end = ts(r["completed_at"])
            if not prev and phase in TERMINAL and (end is None or float(self.clock()) - end > RECENT_S):
                done = list(STEPS)  # first sight, finished long ago: nothing to diff, so nothing to report
            elif phase is not None:
                evs += self._run_events(c, tid, r, phase, done)
            if phase == "running":
                last, ev = self._progress(c, tid, rid, last)
                evs += ev
            out[rid] = {"o": r["ordinal"], "done": done, "fin": phase in TERMINAL, "p": last}
        # keep the newest run and every run that has not finished; older finished runs are settled
        keep_from = min([v["o"] for v in out.values() if not v["fin"]] + [top])
        return {k: v for k, v in out.items() if v["o"] >= keep_from}, evs

    def _run_events(self, c: sqlite3.Connection, tid: str, r: sqlite3.Row, phase: str, done: list[str]) -> list:
        rid, p = r["run_id"], _json(r["payload_json"])
        t_req = ts(r["requested_at"]) or float(self.clock())
        t_start = ts(p.get("startedAt"))
        t_end = ts(r["completed_at"]) or t_start or t_req
        evs: list[dict[str, Any]] = []

        def emit(step: str, t: float, kind: str, **fields: Any) -> None:
            if step not in done:
                done.append(step)
                evs.append(self._ev(tid, f"t3|{rid}|{step}", t, kind, **fields))

        if phase == "queued":
            emit("queued", t_req, "run_queued", run=rid)
            return evs
        if phase == "failed":
            err = self._last_error(c, rid)
            text = err[0] if err else ""
            if BUSY.search(text):
                emit("refused", t_end, "turn_refused", ref=rid, reason="busy")
                if "started" in done or "queued" in done:
                    # seen running: that turn is over, the session waits on its work. Seen queued only: the run
                    # is withdrawn, which releases deadturn's stuck check (C30c); the ref waits in R for W to empty
                    emit("ended", t_end, "turn_ended", run=rid, marker="wait")
                return evs
        if phase == "stopped" and t_start is None:
            # withdrawn before it started: no turn happened. If it was reported queued, end it waiting so the
            # core's stuck timer is released (deadturn C30c); otherwise there is nothing to release.
            if "queued" in done:
                emit("ended", t_end, "turn_ended", run=rid, marker="wait")
            return evs
        if t_start is not None or phase == "running":
            emit("started", t_start or t_req, "turn_started", run=rid)
        if phase == "completed":
            text = self._final_message(c, rid)
            marker, due = apply_markers(text, t_end, *self._marker_args())
            fields: dict[str, Any] = {"run": rid, "marker": marker}
            if due is not None:
                fields["due"] = due
            emit("ended", t_end, "turn_ended", **fields)
        elif phase == "stopped":
            # a human stopped it: the next move is theirs, so the turn ends waiting, never retried
            emit("ended", t_end, "turn_ended", run=rid, marker="wait")
        elif phase == "failed":
            fields = {"run": rid, "error": err[0] if err else f"T3 run {r['status']} with no error item"}
            if err and err[1] == "oom_kill":
                fields["oom"] = True
            emit("failed", t_end, "run_failed", **fields)
        return evs

    def _progress(self, c: sqlite3.Connection, tid: str, rid: str, last: Any) -> tuple[Any, list]:
        """Turn-item activity on a running run since the last poll: one `progress` `output` (DESIGN 7.3)."""
        at = c.execute(f"SELECT max(updated_at) FROM {T_ITEMS} WHERE run_id = ?", (rid,)).fetchone()[0]
        if not isinstance(at, str) or at == last or ts(at) is None:
            return last, []
        return at, [self._ev(tid, f"t3|{rid}|progress|{at}", ts(at), "progress", source="output")]

    def _marker_args(self) -> tuple[Any, bool]:
        return (self.markers if self.markers is not None else DEFAULT_RULES), self.require_marker

    @staticmethod
    def _last_error(c: sqlite3.Connection, rid: str) -> tuple[str, Any] | None:
        row = c.execute(f"SELECT payload_json FROM {T_ITEMS} WHERE run_id = ? AND type = 'error' "
                        "ORDER BY (status = 'failed') DESC, ordinal DESC LIMIT 1", (rid,)).fetchone()
        if row is None:
            return None
        f = _json(row["payload_json"]).get("failure")
        f = f if isinstance(f, dict) else {}
        msg = f.get("message")
        return (msg if isinstance(msg, str) else ""), f.get("code")

    @staticmethod
    def _final_message(c: sqlite3.Connection, rid: str) -> str:
        row = c.execute(f"SELECT payload_json FROM {T_ITEMS} WHERE run_id = ? AND type = 'assistant_message' "
                        "ORDER BY ordinal DESC LIMIT 1", (rid,)).fetchone()
        text = _json(row["payload_json"]).get("text") if row else None
        return text if isinstance(text, str) else ""

    # -- work -----------------------------------------------------------------------------------------------

    def _work(self, c: sqlite3.Connection, tid: str, kids: list[str], prev: dict[str, Any],
              now: float) -> tuple[dict[str, Any], list]:
        """Awaited work now: {work id: (start key, t, wkind, label, due)}; diffed against the cursor."""
        cur: dict[str, tuple[str, float, str, str, float | None]] = {}
        for pt in c.execute(f"SELECT updated_at, payload_json FROM {T_PTHREADS} WHERE thread_id = ?", (tid,)):
            t = ts(pt["updated_at"]) or now
            tasks = _json(pt["payload_json"]).get("pendingBackgroundTasks")
            for task in tasks if isinstance(tasks, list) else []:
                if not isinstance(task, dict) or task.get("awaited") is False:
                    continue
                key = task.get("taskId") or task.get("itemId")
                if isinstance(key, str):
                    label = str(task.get("description") or task.get("command") or "background task")[:120]
                    cur[f"task:{key}"] = (key, t, "command", label, None)
        children: set[str] = set()
        for s in c.execute(f"SELECT subagent_id, child_thread_id, started_at, updated_at FROM {T_SUBAGENTS} "
                           "WHERE thread_id = ? AND status = 'running'", (tid,)):
            t = ts(s["started_at"]) or ts(s["updated_at"])
            if t is None or now - t > SUBAGENT_MAX_AGE_S:
                continue
            cur[f"subagent:{s['subagent_id']}"] = (s["started_at"] or s["updated_at"], t, "subagent", "subagent", None)
            if s["child_thread_id"]:
                children.add(s["child_thread_id"])
        for child in sorted(kids):
            if child in children:
                continue
            run = c.execute(f"SELECT run_id, requested_at FROM {T_RUNS} WHERE thread_id = ? AND status IN "
                            f"({','.join('?' * len(ACTIVE))}) ORDER BY ordinal DESC LIMIT 1",
                            (child, *ACTIVE)).fetchone()
            if run is not None:
                cur[f"child:{child}"] = (run["run_id"], ts(run["requested_at"]) or now, "child", "child thread", None)
        for task in c.execute(f"SELECT task_id, title, next_run_at, updated_at FROM {T_SCHEDULED} "
                              "WHERE thread_id = ? AND enabled = 1 AND next_run_at IS NOT NULL", (tid,)):
            due = ts(task["next_run_at"])
            if due is not None:
                cur[f"timer:{task['task_id']}"] = (task["next_run_at"], ts(task["updated_at"]) or now, "timer",
                                                   str(task["title"])[:120], due)
        evs: list[dict[str, Any]] = []
        for wid in sorted(prev):
            if wid not in cur or cur[wid][0] != prev[wid]:
                evs.append(self._ev(tid, f"t3|{tid}|{wid}|end|{prev[wid]}", now, "work_ended", work=wid))
        for wid in sorted(cur):
            key, t, wkind, label, due = cur[wid]
            if prev.get(wid) == key:
                continue
            fields: dict[str, Any] = {"work": wid, "wkind": wkind, "label": label}
            if due is not None:
                fields["due"] = due
            evs.append(self._ev(tid, f"t3|{tid}|{wid}|start|{key}", t, "work_started", **fields))
        return {wid: v[0] for wid, v in cur.items()}, evs


def make(table: dict[str, Any], cfg: Any) -> T3Adapter:
    """Entry point `deadturn.adapters: t3`, built from the [adapters.t3] table."""
    unknown = sorted(set(table) - {"db", "threads"})
    if unknown:
        raise ValueError(f"unknown [adapters.t3] key {unknown[0]!r}")
    db = table.get("db", DEFAULT_DB)
    if not isinstance(db, str):
        raise ValueError("[adapters.t3] db must be a path string")
    threads = table.get("threads")
    if threads is not None and not (isinstance(threads, list) and all(isinstance(x, str) for x in threads)):
        raise ValueError("[adapters.t3] threads must be a list of thread ids")
    return T3Adapter(db, threads, getattr(cfg, "markers", None), bool(getattr(cfg, "require_marker", False)))
