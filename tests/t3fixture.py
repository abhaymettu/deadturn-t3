"""A T3 state database built from tests/fixtures/schema.sql plus synthetic rows. No row comes from a real install."""

from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
from typing import Any

SCHEMA = os.path.join(os.path.dirname(__file__), "fixtures", "schema.sql")
T0 = 1_780_000_000.0  # a fixed instant; tests offset from it


def iso(t: float) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Fixture:
    def __init__(self, path: str, drop: str | None = None) -> None:
        self.path = path
        self.c = sqlite3.connect(path, isolation_level=None)
        with open(SCHEMA, encoding="utf-8") as f:
            self.c.executescript(f.read())
        if drop:
            self.c.execute(f"DROP TABLE {drop}")
        self._n = 0

    def _id(self, prefix: str) -> str:
        self._n += 1
        return f"{prefix}-{self._n:04d}"

    def thread(self, tid: str, t: float = T0, parent: str | None = None, archived: float | None = None,
               settled: float | None = None) -> None:
        p = {"id": tid, "lineage": {"parentThreadId": parent, "rootThreadId": parent or tid,
                                    "relationshipToParent": "subagent" if parent else None},
             "settledOverride": "settled" if settled else None, "settledAt": iso(settled) if settled else None}
        self.c.execute("INSERT OR REPLACE INTO orchestration_v2_projection_threads (thread_id, project_id, title, "
                       "default_provider, runtime_mode, interaction_mode, created_at, updated_at, archived_at, "
                       "payload_json) VALUES (?, 'proj-1', 'synthetic', 'claudeAgent', 'full-access', 'default', "
                       "?, ?, ?, ?)", (tid, iso(t), iso(t), iso(archived) if archived else None, json.dumps(p)))

    def run(self, rid: str, tid: str, ordinal: int, status: str, requested: float = T0,
            started: float | None = None, completed: float | None = None) -> None:
        p = {"id": rid, "threadId": tid, "ordinal": ordinal, "status": status, "requestedAt": iso(requested),
             "startedAt": iso(started) if started else None, "completedAt": iso(completed) if completed else None}
        self.c.execute("INSERT OR REPLACE INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, "
                       "provider, status, requested_at, completed_at, payload_json) VALUES (?, ?, ?, 'claudeAgent', "
                       "?, ?, ?, ?)", (rid, tid, ordinal, status, iso(requested),
                                       iso(completed) if completed else None, json.dumps(p)))

    def item(self, rid: str, tid: str, kind: str, status: str, t: float, payload: dict[str, Any]) -> None:
        self._n += 1
        p = {"runId": rid, "threadId": tid, "type": kind, "status": status, "ordinal": self._n, **payload}
        self.c.execute("INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id, ordinal, "
                       "type, status, updated_at, payload_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                       (self._id("item"), tid, rid, self._n, kind, status, iso(t), json.dumps(p)))

    def error(self, rid: str, tid: str, message: str, t: float = T0, code: str | None = None) -> None:
        self.item(rid, tid, "error", "failed", t,
                  {"failure": {"class": "provider_error", "code": code, "message": message, "retryable": None}})

    def assistant(self, rid: str, tid: str, text: str, t: float = T0) -> None:
        self.item(rid, tid, "assistant_message", "completed", t, {"text": text, "streaming": False})

    def user(self, rid: str, tid: str, text: str, t: float = T0) -> None:
        self.item(rid, tid, "user_message", "completed", t, {"text": text})

    def pending_tasks(self, tid: str, tasks: list[dict[str, Any]], t: float = T0) -> None:
        self.c.execute("INSERT OR REPLACE INTO orchestration_v2_projection_provider_threads (provider_thread_id, "
                       "thread_id, provider, status, updated_at, payload_json) VALUES (?, ?, 'claudeAgent', 'active', "
                       "?, ?)", (f"pt-{tid}", tid, iso(t), json.dumps({"pendingBackgroundTasks": tasks})))

    def subagent(self, sid: str, tid: str, status: str, started: float, child: str | None = None) -> None:
        self.c.execute("INSERT OR REPLACE INTO orchestration_v2_projection_subagents (subagent_id, thread_id, "
                       "parent_node_id, provider, child_thread_id, origin, status, started_at, updated_at, "
                       "payload_json) VALUES (?, ?, 'node-1', 'claudeAgent', ?, 'app_owned', ?, ?, ?, '{}')",
                       (sid, tid, child, status, iso(started), iso(started)))

    def scheduled(self, task: str, tid: str, next_run: float, enabled: int = 1) -> None:
        self.c.execute("INSERT OR REPLACE INTO scheduled_tasks (task_id, title, prompt, enabled, schedule_json, "
                       "project_id, thread_id, workspace_strategy_json, model_selection_json, runtime_mode, "
                       "interaction_mode, created_by, creation_source, created_at, updated_at, next_run_at, "
                       "last_run_status, run_count) VALUES (?, 'check in', 'synthetic', ?, '{\"type\":\"once\"}', "
                       "'proj-1', ?, '{}', '{}', 'full-access', 'default', 'agent', 'tool', ?, ?, ?, 'never', 0)",
                       (task, enabled, tid, iso(T0), iso(T0), iso(next_run)))

    def sql(self, q: str, *args: Any) -> None:
        self.c.execute(q, args)
