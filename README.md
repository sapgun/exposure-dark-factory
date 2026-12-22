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
- Stage 4 is in progress at packaging time: its baseline gate and the
  amendments/withdrawals item (S4-2R) passed fresh Docker gates, and the
  next item is under way. `stage-4/` is added only if its final checker
  gate passes before the submission cutoff; an in-progress stage folder is
  never included.
