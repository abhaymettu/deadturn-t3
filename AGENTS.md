# AGENTS.md

## Layout

| Path | Role |
|---|---|
| `src/deadturn_t3/adapter.py` | `T3Adapter`, `make` (entry point `deadturn.adapters: t3`), schema guard, run and work diffs |
| `src/deadturn_t3/exec.py` | `deadturn-t3-exec`: one action on stdin, `t3 thread send <thread> -` |
| `tests/fixtures/schema.sql` | DDL of the six T3 tables read, no rows |
| `tests/t3fixture.py` | builds a fixture database with synthetic rows |
| `tests/test_t3.py` | claim tests `test_C54_*`, `test_C55_*`, and the `deadturn scan` end-to-end test |

## Commands

```sh
uv venv .venv
uv pip install --python .venv/bin/python "deadturn @ git+https://github.com/abhaymettu/deadturn@main" pytest==8.3.4 -e .
.venv/bin/python -m pytest -q
```

## Rules

- The database is opened read-only (`mode=ro`). Never write to it.
- Every emitted event passes `deadturn.core.invalid`. Event ids derive from source keys; a re-poll with no change emits nothing.
- Fixture rows are synthetic. Never copy ids, titles, texts or paths from a real T3 install into the repo.
- A new table or column read goes into `REQUIRED` in `adapter.py` and into `tests/fixtures/schema.sql`.
- A status mapping change updates the README table and a `test_C54_*` test in the same commit.
- Prose: no em dashes, no hype, no private paths.
