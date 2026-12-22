# Dark Factory entry

Team: sapgun (solo entrant, three agent seats)
Track: exposure

## How to read this repository

- `FACTORY.md` - the factory: seats, design choices, costs, failure handling
- `mandates/` - one standing instruction file per seat (planner, builder, checker)
- `room.json` - the Band room the factory worked in, downloaded unchanged
  (added at submission time, after the run ends)
- `usage.json` - model usage reported by the harness usage command
- `stage-1/` ... `stage-4/` - one complete, buildable service per completed
  stage, each with its own `Dockerfile`, `RUN.md` and source. Each stage
  folder is the previous one carried forward and extended to that stage's
  spec; earlier folders are not changed once a later spec is opened.

Only completed stage folders are included.

## Run status at packaging time

- `stage-1/` complete: WI-1..WI-8 accepted, fresh Docker gate PASS.
- `stage-2/` complete: S2-1..S2-6 accepted, final clean offline-container
  gate PASS (21 checks / 1,954 assertions, hard-kill/restart durability).
- `stage-3/` complete: final checker gate PASS (releases that require other
  packages, historical as-of queries).
- `stage-4/` complete: S4-1..S4-6 accepted, final checker gate PASS
  (30 checks / 3,140 assertions, probe 77/77; amendments/withdrawals,
  temporal model with late scans, `known` + `as_of` snapshots,
  acceptances/plans/failed upgrades, stage-3 import upgrade). Two
  post-stage improvements were then gated the same way and are included:
  append-only diff journal with snapshot compaction (checker fresh
  Docker PASS, independent durability probe), and a writer-preferring
  RWLock with a heavy-read cap and lockless health/dashboard (checker
  fresh Docker PASS; container smoke 31 checks / 3,374 assertions,
  local smoke 37 checks / 3,944 assertions, stage-1 sample 8/8).
