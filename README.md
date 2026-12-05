# deadturn-t3

A [deadturn](https://github.com/abhaymettu/deadturn) adapter for T3 Code. It reads T3's state database, read-only, and turns runs, errors and awaited work into deadturn schema-v1 events. deadturn decides retry, continue or notify; `deadturn-t3-exec` delivers those actions back into the thread.

One T3 thread is one deadturn session.

## What it reads

| T3 table | Events |
|---|---|
| `orchestration_v2_projection_runs` | `run_queued`, `turn_started`, `turn_ended`, `run_failed`, `turn_refused` |
| `orchestration_v2_projection_turn_items` | the error text (last `error` item) and the final `assistant_message` (completion marker) |
| `orchestration_v2_projection_threads` | which threads to watch; `session_closed` when one is archived, deleted or settled; child threads |
| `orchestration_v2_projection_provider_threads` | `pendingBackgroundTasks`: `work_started` / `work_ended`, kind `command` |
| `orchestration_v2_projection_subagents` | running subagents younger than 3 h: kind `subagent` |
| `scheduled_tasks` | enabled tasks bound to the thread: kind `timer`, `due` = next run |

The database opens with `mode=ro` and a 2 s busy timeout. Event times come from row timestamps. Event ids come from source keys (`t3|<run>|<step>`), and the cursor records what was emitted, so a re-poll with no change emits nothing.

## Enable

```sh
pip install deadturn-t3
```

```toml
# deadturn.toml
[adapters.t3]
db = "~/.t3/userdata/statev2.sqlite"   # the default
# threads = ["<thread id>", ...]       # default: every thread not archived or deleted

[exec]
command = ["deadturn-t3-exec", "--notify-thread", "<thread id>"]
```

Run `deadturn scan` from a systemd timer or cron, or keep `deadturn watch --every 15` running.

## Run status mapping

| T3 run status | Event | Why |
|---|---|---|
| `queued`, `preparing`, `starting` | `run_queued` | accepted, not started; deadturn's stuck timer covers a start that never comes |
| `running`, `waiting` | `turn_started` | the turn is in flight (`waiting` is a live turn paused on input) |
| `running`, with a turn item updated since the last poll | `progress`, source `output` | the turn is moving, so deadturn's `hung` check stays quiet |
| `completed` | `turn_ended`, marker from the final assistant message | deadturn's `[markers]` rules apply |
| `failed` | `run_failed`, `error` = the whole message of the last error item; `oom` when the error code is `oom_kill` | deadturn classifies the full text |
| `failed`, error says background agents or commands are still running | `turn_refused`, `ref` = run id, `reason` = `busy`; then `turn_ended` `wait` if it was seen queued or running | a refusal, not a death: resent once the work ends |
| `interrupted`, `cancelled` or `rolled_back` after it started | `turn_ended`, marker `wait` | a human stopped it; never retried, never nagged |
| `cancelled` before it started | `turn_ended`, marker `wait`, if it was seen queued; else nothing | the message was withdrawn; ending it releases deadturn's stuck check (C30c) |

A terminal run that has a `startedAt` also gets a `turn_started` at that time, so deadturn can judge the run healthy by its length. The first poll of a thread reports its newest run and any older run that has not finished, so a run queued behind a live one is seen as queued, not stuck. A run that finished more than 10 min before that first poll is history: it is recorded, not reported, so turning the plugin on never retries old deaths. Within one poll, work events go out before run events, so a turn end sees the task it left running. Later polls follow every run from the oldest unfinished one, so a run that finishes behind a queued one is not missed.

## Delivering actions

`deadturn-t3-exec` reads one action on stdin and runs `t3 thread send <thread> -` with the message on stdin. T3 queues it as the next turn of a busy thread; nothing is interrupted.

| Action | Thread | Message |
|---|---|---|
| `retry`, `continue` | the session | the `[exec] <type>_text` template if set, else a short default |
| `resend` | the session | the template, else the refused run's own user message, read from the database |
| `notify` | `--notify-thread` | `deadturn <kind> in thread <session>: <detail>`; without the flag it exits 1 |

Its exit status is `t3`'s, which deadturn records as the action result. Any other executor works the same way: one action JSON on stdin (`DESIGN.md` section 4 in deadturn), exit 0 on delivery.

## Limits

- Schema guard: a missing table or column logs one line on stderr and emits nothing. The poll still returns normally, so the rest of `deadturn scan` runs and exits 0.
- A thread that is closed stays closed in deadturn. Unsettling it in T3 does not reopen the session.
- `work_ended` times are the poll time: a finished task leaves no row to time it.
- A refusal seen on the first poll, for a run never seen queued or running, has no turn end to release it: the ref waits for a `work_ended` or a later turn end, or goes to a human when its refusal TTL runs out.
- Status values outside the table above are ignored until the run reaches a known one.
- The table layout is T3's internal projection. It can change with a T3 release; the schema guard turns that into silence plus a log line, never wrong events.

## Develop

```sh
uv venv .venv
uv pip install --python .venv/bin/python "deadturn @ git+https://github.com/abhaymettu/deadturn@main" pytest==8.3.4 -e .
.venv/bin/python -m pytest -q
```

Tests build their database from `tests/fixtures/schema.sql` (DDL only) and hand-written synthetic rows. MIT license.
