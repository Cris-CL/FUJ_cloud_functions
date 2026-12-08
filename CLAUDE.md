# Cloud Functions repo — rules for agents

Cloud Functions for project `test-bigquery-cc`, one folder per function. The function index is in
[README.md](README.md); each function folder has its own `README.md` and `deploy.sh`.

## Git workflow (mandatory)

Every change made in this repo is committed and pushed in the same task. Never end a task with
uncommitted or unpushed changes, and never deploy from a dirty working tree.

1. **Branch** — never commit directly on `main`. Create a branch from an up-to-date `main`:
   `fix/<topic>` for bug fixes, `feat/<topic>` for new work.
2. **Commit** — one commit per logical change. Message format: `<function or area>: <what changed and why>`
   (e.g. `stripe-webhook: process the report before responding so a failed upload returns 500`).
   Plain messages only, no AI attribution trailers.
3. **Push** — `git push -u origin <branch>`.
4. **Pull request** — open one with `gh pr create` against `main`, describing the problem, the fix and
   how it was verified.
5. **Merge** — merge the PR into `main` only after the user approves it, then update local `main`.
6. **Deploy** — only after the change is merged, from a clean `main`:
   `make check <function>` then `make deploy <function>`. A deploy must always correspond to a commit
   that exists on `origin`.

Never commit secrets: `.env` files and service-account keys stay out of git.

## Deploying

- `make list` / `make check <function>` / `make deploy <function>` / `make describe <function>` — one
  function at a time; there is deliberately no "deploy all".
- `DRY_RUN=1 make deploy <function>` prints the gcloud command without running it.
