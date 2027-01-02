# Running the hermes-lcm test suite locally

## Setup

- Create the venv with `uv sync`, then `uv pip install pytest numpy`. CI installs pytest and numpy directly; `pyproject.toml` has no `dev` dependency group, so `uv sync --group dev` fails.
- The real host at `~/.hermes/hermes-agent` cannot be imported locally (missing `ruamel`). Replicate the CI stub at the repo root: `mkdir -p agent`, an empty `agent/__init__.py`, and an `agent/context_engine.py` stub (copy the class from `.github/workflows/ci.yml`). Add `/agent/` and `/.venv/` to `.git/info/exclude` so the stub and venv never get committed.
- `tests/conftest.py` swallows every submodule import error. A missing `agent` stub therefore fails collection as `cannot import name 'LCMEngine'`, not `ModuleNotFoundError: agent`. Recreate the stub before debugging `engine.py`.
- Revert `uv.lock` churn after `uv sync` (`git checkout -- uv.lock`) before staging anything.

## Running

- Run `.venv/bin/python -m pytest tests/... -q` from the repo root; no `PYTHONPATH` is needed with the stub in place.
- Run the async feature suite as `tests/test_async_background_compaction_*.py`.

## Attributing failures

- Before attributing a full-suite failure to your change, reproduce it on a clean tree (e.g. `git stash -u`, rerun the failing subset, restore). Pre-existing environment failures exist; only failures that appear with your change and not without it count as regressions.
- A stash only isolates uncommitted work. Once your fix is committed (or rebased onto a moved base), isolate the base instead: `git worktree add /tmp/<repo>-base <base-sha>`, run the failing subset there, then `git worktree remove --force` it. A fresh worktree lacks the gitignored `agent/` import stub (and `.venv`), so copy `agent/` from the main worktree and symlink `.venv` first — otherwise collection fails with `cannot import name 'LCMEngine'` and tells you nothing about the code.
- Prove new regression tests are RED before GREEN: stash only the implementation file (`git stash push -- <impl>.py`, leaving the test file in place), run the new tests and confirm every one fails, then `git stash pop`. Tests that pass on the old code prove nothing about the fix.
