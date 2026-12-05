"""Claim tests C54, C55 (deadturn DESIGN 12) and the end-to-end path through `deadturn scan`."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time

import pytest
from deadturn.core import invalid

from deadturn_t3.adapter import T3Adapter, make
from t3fixture import T0, Fixture

TID = "thread-a"
BUSY = ("The runtime is still running background agents or commands, and this change would interrupt them. "
        "Wait for them to finish, then send again.")
BIN = os.path.dirname(sys.executable)


@pytest.fixture
def fx(tmp_path):
    f = Fixture(str(tmp_path / "state.sqlite"))
    f.thread(TID)
    return f


def adapter(fx: Fixture, now: float = T0 + 60, **kw) -> T3Adapter:
    return T3Adapter(fx.path, clock=lambda: now, **kw)


def poll(a: T3Adapter, cur=None):
    evs, cur = a.poll(cur)
    for e in evs:
        assert invalid(e) is None, e
    json.dumps(cur)  # the cursor is stored as JSON
    return evs, cur


def kinds(evs):
    return [e["kind"] for e in evs]


def scan(cfg, state_dir) -> subprocess.CompletedProcess:
    return subprocess.run([os.path.join(BIN, "deadturn"), "--config", str(cfg), "--state-dir", str(state_dir), "scan"],
                          capture_output=True, text=True, timeout=60)


# -- C54 -----------------------------------------------------------------------------------------------------

def test_C54_failed_run_yields_run_failed_with_whole_error_text(fx):
    text = "upstream connection reset\n" + "x" * 5200 + "\nend of trace"
    fx.run("run-1", TID, 1, "failed", requested=T0, started=T0 + 1, completed=T0 + 30)
    fx.error("run-1", TID, "first, earlier error", t=T0 + 10)
    fx.error("run-1", TID, text, t=T0 + 29)
    evs, _ = poll(adapter(fx))
    assert kinds(evs) == ["turn_started", "run_failed"]
    failed = evs[1]
    assert failed["error"] == text and len(failed["error"]) > 5000
    assert failed["run"] == "run-1" and failed["session"] == TID
    assert failed["t"] == pytest.approx(T0 + 30) and evs[0]["t"] == pytest.approx(T0 + 1)
    assert failed["eid"] == "t3|run-1|failed"


def test_C54_oom_kill_code_sets_oom(fx):
    fx.run("run-1", TID, 1, "failed", started=T0 + 1, completed=T0 + 9)
    fx.error("run-1", TID, "process exited", code="oom_kill")
    evs, _ = poll(adapter(fx))
    assert evs[-1]["kind"] == "run_failed" and evs[-1]["oom"] is True


def test_C54_background_work_refusal_yields_turn_refused(fx):
    fx.run("run-1", TID, 1, "failed", started=T0 + 1, completed=T0 + 2)
    fx.error("run-1", TID, BUSY, t=T0 + 2)
    evs, _ = poll(adapter(fx))
    assert kinds(evs) == ["turn_refused"]
    assert evs[0]["ref"] == "run-1" and evs[0]["reason"] == "busy"


def test_C54_refusal_after_a_seen_start_ends_that_turn_waiting(fx):
    fx.run("run-1", TID, 1, "running", started=T0 + 1)
    a = adapter(fx)
    evs, cur = poll(a)
    assert kinds(evs) == ["turn_started"]
    fx.run("run-1", TID, 1, "failed", started=T0 + 1, completed=T0 + 2)
    fx.error("run-1", TID, BUSY, t=T0 + 2)
    evs, _ = poll(a, cur)
    assert kinds(evs) == ["turn_refused", "turn_ended"] and evs[1]["marker"] == "wait"


def test_C54_repoll_with_no_change_yields_no_events(fx):
    fx.run("run-1", TID, 1, "failed", started=T0 + 1, completed=T0 + 30)
    fx.error("run-1", TID, "connection reset")
    fx.pending_tasks(TID, [{"taskId": "task-1", "kind": "command", "description": "tests", "awaited": True}])
    fx.scheduled("sched-1", TID, T0 + 900)
    a = adapter(fx)
    evs, cur = poll(a)
    assert evs
    again, cur2 = poll(a, cur)
    assert again == [] and cur2 == cur


def test_C54_eids_derive_from_source_keys(fx):
    fx.run("run-1", TID, 1, "completed", started=T0 + 1, completed=T0 + 200)
    fx.assistant("run-1", TID, "All done.\nStop: done")
    first, _ = poll(adapter(fx))
    second, _ = poll(adapter(fx, now=T0 + 700))  # fresh cursor, later clock: same events
    assert first == second


def test_C54_status_lifecycle_and_marker(fx):
    fx.run("run-1", TID, 1, "queued", requested=T0)
    a = adapter(fx)
    evs, cur = poll(a)
    assert kinds(evs) == ["run_queued"] and evs[0]["t"] == pytest.approx(T0)
    fx.run("run-1", TID, 1, "running", requested=T0, started=T0 + 5)
    evs, cur = poll(a, cur)
    assert kinds(evs) == ["turn_started"]
    fx.run("run-1", TID, 1, "completed", requested=T0, started=T0 + 5, completed=T0 + 300)
    fx.assistant("run-1", TID, "first draft", t=T0 + 100)
    fx.assistant("run-1", TID, "Report.\nStop: waiting for review", t=T0 + 299)
    evs, cur = poll(a, cur)
    assert kinds(evs) == ["turn_ended"] and evs[0]["marker"] == "wait"
    fx.run("run-2", TID, 2, "completed", requested=T0 + 400, started=T0 + 401, completed=T0 + 500)
    fx.assistant("run-2", TID, "no marker here", t=T0 + 499)
    evs, _ = poll(adapter(fx, require_marker=True), cur)
    assert kinds(evs) == ["turn_started", "turn_ended"] and evs[1]["marker"] == "none"


def test_C54_queued_run_behind_a_live_turn_does_not_hide_its_end(fx):
    fx.run("run-1", TID, 1, "running", started=T0 + 1)
    a = adapter(fx)
    _, cur = poll(a)
    fx.run("run-2", TID, 2, "queued", requested=T0 + 10)
    evs, cur = poll(a, cur)
    assert kinds(evs) == ["run_queued"]
    fx.run("run-1", TID, 1, "completed", started=T0 + 1, completed=T0 + 20)
    fx.run("run-2", TID, 2, "running", requested=T0 + 10, started=T0 + 21)
    evs, cur = poll(a, cur)
    assert [(e["kind"], e["run"]) for e in evs] == [("turn_ended", "run-1"), ("turn_started", "run-2")]
    assert sorted(cur["threads"][TID]["runs"]) == ["run-2"]


def test_C54_stopped_runs_end_waiting_and_withdrawn_runs_release_the_queue(fx):
    fx.run("run-1", TID, 1, "interrupted", started=T0 + 1, completed=T0 + 50)
    evs, cur = poll(adapter(fx))
    assert kinds(evs) == ["turn_started", "turn_ended"] and evs[1]["marker"] == "wait"
    # seen queued, then withdrawn before it started: a turn_ended wait for that run clears the core's queue (C30c)
    fx.run("run-2", TID, 2, "queued", requested=T0 + 60)
    evs, cur = poll(adapter(fx), cur)
    assert [(e["kind"], e["run"]) for e in evs] == [("run_queued", "run-2")]
    fx.run("run-2", TID, 2, "cancelled", requested=T0 + 60, completed=T0 + 61)
    evs, cur = poll(adapter(fx), cur)
    assert [(e["kind"], e["run"], e["marker"]) for e in evs] == [("turn_ended", "run-2", "wait")]
    # withdrawn before it was ever seen: nothing queued, nothing to release
    fx.run("run-3", TID, 3, "cancelled", requested=T0 + 70, completed=T0 + 71)
    evs, _ = poll(adapter(fx), cur)
    assert evs == []


def test_C54_awaited_work_diffs_into_started_and_ended(fx):
    now = T0 + 3600
    fx.thread("thread-child", parent=TID)
    fx.run("run-c", "thread-child", 1, "running", requested=T0 + 5, started=T0 + 6)
    fx.pending_tasks(TID, [{"taskId": "task-1", "kind": "command", "description": "build"},
                           {"taskId": "task-2", "kind": "command", "awaited": False}])
    fx.subagent("sub-young", TID, "running", started=now - 600)
    fx.subagent("sub-old", TID, "running", started=now - 4 * 3600)
    fx.subagent("sub-done", TID, "completed", started=now - 60)
    fx.scheduled("sched-1", TID, T0 + 7200)
    fx.scheduled("sched-off", TID, T0 + 7200, enabled=0)
    a = adapter(fx, now=now, threads=[TID])
    evs, cur = poll(a)
    started = {e["work"]: e for e in evs if e["kind"] == "work_started"}
    assert sorted(started) == ["child:thread-child", "subagent:sub-young", "task:task-1", "timer:sched-1"]
    assert {e["wkind"] for e in started.values()} == {"child", "subagent", "command", "timer"}
    assert started["timer:sched-1"]["due"] == pytest.approx(T0 + 7200)
    assert started["subagent:sub-young"]["t"] == pytest.approx(now - 600)
    fx.pending_tasks(TID, [])
    fx.sql("UPDATE orchestration_v2_projection_subagents SET status = 'completed' WHERE subagent_id = 'sub-young'")
    fx.scheduled("sched-1", TID, T0 + 9000)  # rescheduled: the old timer ends, a new one starts
    evs, _ = poll(a, cur)
    assert [(e["kind"], e["work"]) for e in evs] == [
        ("work_ended", "subagent:sub-young"), ("work_ended", "task:task-1"), ("work_ended", "timer:sched-1"),
        ("work_started", "timer:sched-1")]


def test_C54_settled_or_archived_thread_closes_the_session_once(fx):
    fx.thread("thread-b")
    fx.thread("thread-old", settled=T0 - 100)  # closed before it was ever seen: nothing
    fx.run("run-1", TID, 1, "running", started=T0 + 1)
    a = adapter(fx)
    _, cur = poll(a)
    fx.thread(TID, settled=T0 + 500)
    fx.thread("thread-b", archived=T0 + 600)
    evs, cur = poll(a, cur)
    assert sorted((e["session"], e["kind"], e["t"]) for e in evs) == [
        (TID, "session_closed", pytest.approx(T0 + 500)), ("thread-b", "session_closed", pytest.approx(T0 + 600))]
    assert poll(a, cur)[0] == []


def test_C54_make_rejects_unknown_keys():
    with pytest.raises(ValueError):
        make({"database": "x"}, None)
    with pytest.raises(ValueError):
        make({"threads": "thread-a"}, None)


# -- C55 -----------------------------------------------------------------------------------------------------

def test_C55_missing_required_table_yields_no_events_and_one_log_line(tmp_path, capsys):
    f = Fixture(str(tmp_path / "state.sqlite"), drop="orchestration_v2_projection_subagents")
    f.thread(TID)
    f.run("run-1", TID, 1, "failed", started=T0 + 1, completed=T0 + 2)
    f.error("run-1", TID, "connection reset")
    evs, cur = T3Adapter(f.path).poll({"keep": 1})
    assert evs == [] and cur == {"keep": 1}
    err = capsys.readouterr().err.strip().splitlines()
    assert len(err) == 1 and "orchestration_v2_projection_subagents" in err[0]


def test_C55_missing_column_is_a_schema_mismatch(tmp_path, capsys):
    f = Fixture(str(tmp_path / "state.sqlite"))
    f.sql("ALTER TABLE scheduled_tasks DROP COLUMN next_run_at")
    assert T3Adapter(f.path).poll(None) == ([], None)
    assert "scheduled_tasks.next_run_at" in capsys.readouterr().err


def test_C55_scan_with_the_plugin_against_a_broken_db_exits_0(tmp_path):
    f = Fixture(str(tmp_path / "state.sqlite"), drop="orchestration_v2_projection_runs")
    cfg = tmp_path / "deadturn.toml"
    cfg.write_text(f'[adapters.t3]\ndb = "{f.path}"\n')
    p = scan(cfg, tmp_path / "st")
    assert p.returncode == 0, p.stderr
    assert p.stdout == ""
    assert [ln for ln in p.stderr.splitlines() if "deadturn-t3" in ln and "missing" in ln]


# -- end to end ----------------------------------------------------------------------------------------------

def test_e2e_scan_loads_plugin_and_retries_a_failed_run(tmp_path):
    t = time.time() - 300  # five minutes ago: recent enough to report, and any backoff has come due
    f = Fixture(str(tmp_path / "state.sqlite"))
    f.thread(TID, t=t)
    f.run("run-1", TID, 1, "failed", requested=t, started=t + 1, completed=t + 30)
    f.error("run-1", TID, "socket hang up: connection reset by peer", t=t + 29)
    sent = tmp_path / "sent.txt"
    fake = tmp_path / "t3"
    fake.write_text(f'#!/bin/sh\necho "$@" > "{sent}"\ncat >> "{sent}"\n')
    fake.chmod(0o755)
    cfg = tmp_path / "deadturn.toml"
    cfg.write_text(f'[adapters.t3]\ndb = "{f.path}"\n\n[exec]\n'
                   f'command = {json.dumps([sys.executable, "-m", "deadturn_t3.exec", "--t3", str(fake)])}\n')
    p = scan(cfg, tmp_path / "st")
    assert p.returncode == 0, p.stderr
    acts = [json.loads(ln) for ln in p.stdout.splitlines()]
    assert [(x["type"], x["session"], x["run"], x["cls"]) for x in acts] == [("retry", TID, "run-1", "connection")]
    lines = sent.read_text().splitlines()
    assert lines[0] == f"thread send {TID} -" and "connection" in lines[1]


def test_C54_first_poll_reports_an_unfinished_older_run_before_a_newer_queued_one(fx):
    fx.run("run-1", TID, 1, "running", requested=T0, started=T0 + 1)
    fx.run("run-2", TID, 2, "queued", requested=T0 + 30)
    evs, _ = poll(adapter(fx))
    assert [(e["kind"], e["run"]) for e in evs] == [("turn_started", "run-1"), ("run_queued", "run-2")]


def test_C54_turn_item_activity_on_a_running_run_is_progress(fx):
    fx.run("run-1", TID, 1, "running", requested=T0, started=T0 + 1)
    fx.assistant("run-1", TID, "working", t=T0 + 5)
    evs, cur = poll(adapter(fx, now=T0 + 10))
    assert kinds(evs) == ["turn_started", "progress"] and evs[1]["source"] == "output"
    evs, cur = poll(adapter(fx, now=T0 + 20), cur)
    assert evs == []  # nothing new
    fx.assistant("run-1", TID, "more", t=T0 + 40)
    evs, _ = poll(adapter(fx, now=T0 + 50), cur)
    assert kinds(evs) == ["progress"] and evs[0]["t"] == pytest.approx(T0 + 40)


def test_C54_first_poll_reports_no_run_that_finished_long_before(fx):
    # attaching to a database with deaths from days ago sends nothing into those threads
    fx.thread("old")
    fx.run("run-old", "old", 1, "failed", requested=T0 - 3 * 86400, started=T0 - 3 * 86400 + 5,
           completed=T0 - 3 * 86400 + 60)
    fx.error("run-old", "old", "API Error: 529 overloaded", T0 - 3 * 86400 + 60)
    fx.run("run-done", TID, 1, "completed", requested=T0 - 86400, started=T0 - 86400 + 1, completed=T0 - 86000)
    fx.assistant("run-done", TID, "no marker here", T0 - 86000)
    a = adapter(fx, now=T0 + 60, require_marker=True)
    evs, cur = poll(a)
    assert evs == []
    # a death within the last 600 s is still news on first sight
    fx.thread("fresh")
    fx.run("run-new", "fresh", 1, "failed", requested=T0, started=T0 + 1, completed=T0 + 30)
    fx.error("run-new", "fresh", "API Error: 529 overloaded", T0 + 30)
    evs, cur = poll(a, cur)
    assert [(e["kind"], e["session"]) for e in evs] == [("turn_started", "fresh"), ("run_failed", "fresh")]
    # and a new run in an old thread is reported as usual
    fx.run("run-old2", "old", 2, "failed", requested=T0 + 40, started=T0 + 41, completed=T0 + 50)
    fx.error("run-old2", "old", "API Error: 529 overloaded", T0 + 50)
    evs, _ = poll(a, cur)
    assert [(e["kind"], e["run"]) for e in evs] == [("turn_started", "run-old2"), ("run_failed", "run-old2")]


def test_C54_a_queued_run_then_refused_is_a_refusal_not_a_death(fx):
    from deadturn.core import fold
    fx.run("run-a", TID, 1, "completed", requested=T0, started=T0 + 1, completed=T0 + 10)
    fx.assistant("run-a", TID, "Stop: done", T0 + 10)
    evs, cur = poll(adapter(fx, now=T0 + 20))
    out = list(evs)
    fx.run("run-b", TID, 2, "queued", requested=T0 + 30)
    evs, cur = poll(adapter(fx, now=T0 + 35), cur)
    out += evs
    fx.run("run-b", TID, 2, "failed", requested=T0 + 30, completed=T0 + 40)
    fx.error("run-b", TID, BUSY, T0 + 40)
    evs, cur = poll(adapter(fx, now=T0 + 45), cur)
    out += evs
    assert [(e["kind"], e.get("run") or e.get("ref")) for e in evs] == [("turn_refused", "run-b"), ("turn_ended", "run-b")]
    _, acts = fold(out + [{"v": 1, "eid": f"k{i}", "t": T0 + 50 + 15 * i, "kind": "tick"} for i in range(80)])
    # no stuck death and no retry: the ref is resent, and with no new turn after it the human hears of it
    assert [(a["type"], a["kind"]) for a in acts] == [("resend", "resend"), ("notify", "no_restart")]
    assert acts[0]["ref"] == "run-b"


def test_C54_work_events_of_one_poll_go_before_its_run_events(fx):
    # the turn ends and its background task shows up in the same poll: the task was first, so no resend yet
    from deadturn.core import fold
    fx.run("run-a", TID, 1, "running", requested=T0, started=T0 + 1)
    evs, cur = poll(adapter(fx, now=T0 + 5))
    out = list(evs) + [{"v": 1, "eid": "ref1", "t": T0 + 6, "kind": "turn_refused", "session": TID, "ref": "m1",
                        "reason": "busy"}]
    fx.run("run-a", TID, 1, "completed", requested=T0, started=T0 + 1, completed=T0 + 20)
    fx.assistant("run-a", TID, "Stop: done", T0 + 20)
    fx.pending_tasks(TID, [{"taskId": "bg1", "command": "npm test"}], T0 + 15)
    evs, cur = poll(adapter(fx, now=T0 + 30), cur)
    assert kinds(evs) == ["work_started", "turn_ended"]
    _, acts = fold(out + evs)
    assert [a["type"] for a in acts] == []


def test_C54_a_cut_character_in_the_error_text_keeps_the_death(fx):
    fx.run("run-1", TID, 1, "failed", requested=T0, started=T0 + 1, completed=T0 + 30)
    fx.error("run-1", TID, "API Error: 529 overloaded \ud83d", T0 + 30)
    evs, _ = poll(adapter(fx))
    dead = [e for e in evs if e["kind"] == "run_failed"]
    assert len(dead) == 1 and dead[0]["error"] == "API Error: 529 overloaded �"
