# Running the Stage-4 exposure service

The service is Python 3.12 plus its standard library. The image installs
nothing, needs no outbound network at run time, and needs no manual setup.

## Docker

Build from this directory (`stage-4/`):

```sh
docker build -t exposure-stage4 .
```

Run (binds `0.0.0.0:$PORT`, default 8080; ready within 60s):

```sh
docker run -d --name exposure -e PORT=8080 -p 8080:8080 exposure-stage4
```

Health check:

```sh
curl http://localhost:8080/health
# {"status":"ok"}
```

State lives in `DATA_DIR` (`/app/data` in the image) on the container disk, so
it survives `docker stop` / `docker start`, process restarts, and hard kills.
`docker rm` also removes the container disk; mount a volume
(`-v exposure-data:/app/data`) if the data must outlive the container and to
keep the same state across container replacement.

## Host (no Docker)

PowerShell:

```powershell
$env:PORT="18080"
$env:DATA_DIR="$env:TEMP\exposure-data"
python stage-4\server.py
```

POSIX:

```sh
PORT=18080 DATA_DIR=/tmp/exposure-data python3 stage-4/server.py
```

`PORT` defaults to 8080 and `DATA_DIR` to `/app/data`.

## Smoke checks

Local spawn (starts its own server with a temporary `DATA_DIR`):

```sh
python stage-4/tests/smoke.py
```

Against an already-running service (restart checks skipped):

```sh
python stage-4/tests/smoke.py --base-url http://127.0.0.1:8080
```

The smoke covers Stage 1–4 behavior including reset validation, routing/auth,
feed/advisories/amendments/withdrawals/exploits, deployments/late scans/changes,
exposures/summary with `as_of` and `known`, acceptances/plans/failed upgrades,
and export/import round-trip (including Stage-1/2/3 upgrades) plus durability
across a hard kill.

