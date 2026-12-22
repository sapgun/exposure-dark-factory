# Running the Stage-3 exposure service

The service is Python 3.12 plus its standard library. The image installs
nothing, needs no outbound network at run time, and needs no manual setup.

## Docker

Build from this directory (`stage-3/`):

```sh
docker build -t exposure-stage3 .
```

Run (binds `0.0.0.0:$PORT`, default 8080; ready within 60s):

```sh
docker run -d --name exposure -e PORT=8080 -p 8080:8080 exposure-stage3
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
python Stage-3\server.py
```

POSIX:

```sh
PORT=18080 DATA_DIR=/tmp/exposure-data python3 Stage-3/server.py
```

`PORT` defaults to 8080 and `DATA_DIR` to `/app/data`.

## Smoke checks

Local spawn (starts its own server with a temporary `DATA_DIR`):

```sh
python Stage-3/tests/smoke.py
```

Against an already-running service (restart checks skipped):

```sh
python Stage-3/tests/smoke.py --base-url http://127.0.0.1:8080
```

The smoke covers WI-1..WI-7 behavior including reset validation, routing/auth,
feed/advisories, deployments/scans/changes, exposures/summary, plans, and
export/import round-trip plus durability across a hard kill.

