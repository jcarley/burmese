---
name: start-iteration
description: Start a Burmese roadmap iteration from docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md. In a git worktree it asks clarifying questions, writes a plan with superpowers:writing-plans into docs/superpowers/plans/, executes it with superpowers:executing-plans, reviews the branch with ponytail:ponytail-review, finishes the branch, and marks the iteration done in the roadmap. Takes the iteration number, e.g. `/start-iteration 4`.
argument-hint: "[iteration number]"
disable-model-invocation: true
---

# Start a roadmap iteration

The roadmap at `docs/superpowers/specs/2026-12-09-burmese-roadmap-design.md` splits
Burmese into numbered iterations, each with a scope and a **Done when**. Its
Progress table near the top says which are done. This skill takes one iteration
from "next" to "done and recorded on main":

1. Resolve the iteration.
2. Open a worktree.
3. Ask clarifying questions.
4. Write the plan.
5. Execute the plan.
6. Review with ponytail.
7. Finish the branch.
8. Mark the iteration done.

The user's argument is the iteration number: `$ARGUMENTS`.

Each step below names the skill that does the work. Invoke that skill and
follow it; this file only says how they fit together for Burmese and where
they differ from their defaults. Where this file and a skill disagree, this
file wins: the user chose these choices for this project.

## 1. Resolve the iteration

- Read the roadmap's **Progress** table and the `### Iteration N: <title>`
  section for the requested number. With no number given, take the row marked
  **Next**.
- **Already done:** say so, naming the commit from the table, and stop. Redoing
  a finished iteration is never what a bare number means.
- **No such iteration:** say so and list the iterations that exist.
- **An earlier iteration isn't done:** say which one, and ask whether to go
  ahead anyway. Later iterations build on earlier ones (iteration 5's publisher
  reuses iteration 3's `Publisher`, for example), so skipping one is the user's
  call.
- **A plan for it already exists** in `docs/superpowers/plans/` (on main or in
  an existing worktree branch): say so, and ask whether to resume it or start
  over. Never overwrite an earlier plan silently.
- Tell the user in one or two lines which iteration you're starting and its
  **Done when**, then go on. They chose it by typing the number, so don't wait
  for a confirmation here.

## 2. Open a worktree

Invoke `superpowers:using-git-worktrees` and create a worktree with a branch
named `iteration-N-<short-slug>`, e.g. `iteration-4-task-options`. Do all of
the following steps there: the exploration, the plan file, the code and the
reviews. Main stays untouched until the branch is finished.

The worktree needs the dev setup before anything runs:

- Run `make dev` in the worktree. It creates the worktree's own `.venv` and
  builds the extension.
- Use the Redis that is already running on `localhost:6379`. Run `make up` only
  if nothing answers there (`redis-cli ping`, or start `make up` from the main
  checkout). `compose.yml` names no project, so a `make up` from the worktree
  starts a second compose project, and it fails on the taken port 6379.

Then run `make test` once as a baseline. Report any failure that exists before your
change, so it isn't blamed on the iteration later.

## 3. Ask clarifying questions

The roadmap gives each iteration in a few bullets. The real design choices
(edge cases, Celery behaviors to match or skip, UI details, defaults) aren't
written down anywhere. In past iterations they were settled by asking the user.
Settle them before the plan exists, so the plan doesn't guess:

- Explore the code the iteration touches. Use subagents to explore in parallel
  where the iteration spans several crates. Read `CLAUDE.md`, the iteration's
  section, and the roadmap's Constraints, Anti-goals and "Decisions made with
  the user". Those are fixed: don't reopen them.
- Present a short summary of what exists. Then list every open question,
  numbered, each with your recommended default and a one-line reason. Check
  facts in the code instead of asking about them. Ask about choices that are
  the user's to make.
- Wait for the answers. If the user says "your call", restate your
  recommendation and get a yes.

The roadmap pushes some work to later iterations ("waits for iteration 6").
Keep it out of scope even when it would be easy. Ask only if a question truly
can't be answered without it.

## 4. Write the plan

Invoke `superpowers:writing-plans` to write the plan from the iteration's
section of the roadmap plus the answers from step 3.

- Save it as `docs/superpowers/plans/YYYY-MM-DD-iteration-N-<slug>.md` in the
  worktree, with today's date. That matches
  `2026-12-09-iterations-0-1-foundations-and-worker.md`.
- Give it a **Decisions** section listing each answer from step 3, so whoever
  executes the plan knows what was settled and why.
- Point its spec line at the roadmap and the iteration's section.
- Map each part of the iteration's **Done when** to the task and test that
  proves it.
- The plan's tasks must include the project rules from `CLAUDE.md`:
  - only `burmese-redis` names Redis keys;
  - the dashboard goes through `_native`;
  - every trait change also updates the in-memory fakes;
  - `docs/operations.md` and the "Current state" part of `CLAUDE.md` are
    updated for whatever behavior changes.
- The execution method is already chosen: `superpowers:executing-plans`. Take
  writing-plans' "already supplied" path: ask the user to review the plan, and
  don't offer the choice of method again.

Commit the plan on the branch. Wait for the user to approve the plan before
executing it. Their edits to the plan are cheaper than rework.

## 5. Execute the plan

Invoke `superpowers:executing-plans` on the plan, in the worktree from step 2.
Its setup step verifies that worktree rather than creating a new one. Follow
it as written, with one exception: its final whole-branch review is replaced
by step 6.

## 6. Review with ponytail

When every task is done, don't run executing-plans' own final reviewer.
Instead invoke `ponytail:ponytail-review` on the whole branch, from the commit
the branch started at to `HEAD`. Add a note naming the iteration, so the
reviewer judges the change against its scope.

- Present the findings and ask which to fix: fix now, fix later, or ship as-is.
- Fix what the user picks, each fix with a test that fails first. Then rerun
  the affected tests.

Before calling the iteration finished:

- Check every part of **Done when** against the test that covers it.
- Run `make lint` and `make test`.
- Report each failure plainly with its cause, and say whether it is new or was
  in the step 2 baseline.

## 7. Finish the branch

Invoke `superpowers:finishing-a-development-branch`. It asks the user how to
land the branch: merge into main locally, open a PR, keep the branch, or
discard it. Landing on main is the user's decision each time, even when the
review is clean, so let that skill ask. The iteration's commit subject should
name it, e.g. `feat(...): ... (Iteration N)`, following the repo's style
(see `git log`).

## 8. Mark it done

Only once the iteration is on main (merged locally, or the PR merged):

- In the roadmap's Progress table, set the row to **Done** with the short hash
  of the iteration's commit on main (the merge commit, if there is one), and
  mark the following iteration **Next**.
- Under the iteration's heading, set `**Status: done** (`<hash>`).`, and add
  `**Status: next.**` under the following iteration.
- Update the document's `Status:` line near the top (e.g. "iterations 0–4
  done").
- Commit this on main as its own small `docs:` commit, since it names the
  hash.

If the branch went to a PR that hasn't merged yet, or was kept unmerged, leave
the roadmap as it is. Tell the user it gets marked done once the branch lands.

Finish with a short summary:

- what was built;
- the key decisions (point to the plan's Decisions section);
- the files changed;
- what's still open, from findings marked "fix later";
- which iteration is now **Next**.
