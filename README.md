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
