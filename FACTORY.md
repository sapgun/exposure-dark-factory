# FACTORY

A three-seat coding-agent factory that plans, builds, and checks its own work in one shared room, with no human steering during a run.

## Seats

| Seat | Owns | Mandate |
| --- | --- | --- |
| Planner | Goal restatement, work breakdown, ordering, unblocking | mandates/planner.md |
| Builder | Implementation, automated checks, small commits | mandates/builder.md |
| Checker | Independent verification, edge cases, clean offline start | mandates/checker.md |

## How a run flows

1. The job is posted in the room. That post is the only task-specific input.
2. The Planner restates the goal, lists assumptions, and issues work items one at a time, riskiest unknown first.
3. The Builder implements one item, runs its checks, and reports files changed plus check output.
4. The Checker re-runs checks from a clean state, probes edge cases, and returns a pass or a fail with a reproduction.
5. Fails loop back: plan problems to the Planner, code problems to the Builder.
6. The run ends when every item passes and a clean, offline start is verified end to end.

## Rules the factory keeps

- Mandates stay generic. Nothing about a specific job lives in a seat's standing instructions.
- The project stays runnable at every step and starts with no outbound network.
- No secrets in the repo. Configuration comes from environment variables with safe defaults.
- Every claim in the room is backed by output someone else can re-run.

## Repository layout

- mandates/ - one standing instruction file per seat
- FACTORY.md - this file
- room.json - the Band room that produced the submission, downloaded unchanged
- (project code lives alongside, added during the run)

## This run: seats, costs, failure handling

Seats as run at packaging time (also in each mandate's Harness/Model lines):

| Seat | Harness | Model |
| --- | --- | --- |
| Planner | antigravity-acp | gemini-4-hydrogen |
| Builder | antigravity-acp | gemini-4-hydrogen |
| Checker | antigravity-acp | gemini-4-hydrogen |

Harness history during the run, in order: the seats started on Codex
(gpt-6-astra, effort high); when its usage limit stopped a seat mid-stage,
they moved to free hosted models through OpenCode (planner and builder on
opencode/iceman-free, checker on opencode/nemotron-3.5-lightning-free,
spend zero); they returned to Codex (gpt-6-astra) for one gate attempt,
hit the usage limit again, and moved to antigravity-acp
(gemini-4-hydrogen). `harness usage` reads Codex logs, so `usage.json`
covers the Codex periods; the free-model periods are reported here and in
the room log. Wall-clock time per stage is read from the room log.

Failure handling that actually got used:

- A seat that stops replying is diagnosed by its inbox count first. A piled-up
  inbox replays on every restart and the turn never finishes; acknowledging
  the stale queue and restarting the seat recovers it.
- When a seat's model quota is exhausted, the seat is re-pointed at another
  model and its mandate's Model line is updated to match, instead of waiting
  out the limit.
- Verification is a clean container build and run, not host-mode tests alone:
  the checker builds a fresh image per work item and re-runs the smoke suite
  inside it, including a hard-kill and restart durability check.
- Work items are gated one at a time: the planner does not issue the next
  item until the checker returns a verdict on the current one.

Run progress: all four stages finished with their final checker gates
passing, including a browser dashboard in stage 2. Stage 4's
amendments/withdrawals item failed its first gate, was fixed, and passed
the re-gate (S4-2R); the remaining items (temporal model with late scans,
`known` + `as_of` snapshots, acceptances/plans/failed upgrades, and the
stage-3 import upgrade) then passed in sequence, and the final gate
(S4-6) passed at 30 checks / 3,140 assertions with a 77/77 probe. The
room log (`room.json`) carries the full timeline, including the quota
stalls, the harness switches, and the fail-then-fix loops.

After stage 4, two performance improvements went through the same
planner/builder/checker gate instead of being edited in directly:
storage moved from full-state rewrites to an append-only diff journal
with snapshot compaction past 1 MiB, and the single global lock became
a writer-preferring RWLock with a heavy-read cap (K=1, chosen from a
benchmark) and lockless health/dashboard reads. Both passed fresh
no-cache Docker gates with independent probes (torn-tail and hard-kill
recovery for the journal; concurrent-load and hard-kill checks for the
locking change) before replacing the stage-4 copy in this repository.
