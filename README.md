# dabbawala

> Named after Mumbai's [dabbawalas](https://en.wikipedia.org/wiki/Dabbawala) —
> the lunchbox-delivery network famous for picking up thousands of items,
> routing them in strict order, and never losing one.

A project-agnostic experiment queue runner. One persistent daemon walks a
shared `queue.yaml`, runs each `pending` job in its declared `project_root`,
and updates the file in place.

## Files

- `dabbawala.py` — the runner
- `queue.yaml` — the shared queue (jobs from any project; gitignored)
- `<queue-stem>_runner.log` — daemon stdout (gitignored)
- `<queue-stem>_runner.pid` — running daemon's PID (gitignored)

## Queue schema

```yaml
defaults:                       # optional — applied to every job that
  project_root: /path/...        # doesn't override these fields itself
  guard_pattern: "run.py"        # pgrep -f regex; empty = no GPU guard
jobs:
  - id: my_job
    command: venv/bin/python run.py ...
    # optional per-job overrides:
    project_root: /other/project
    guard_pattern: "train.py"
```

The runner re-reads the file before every job, so you can edit it at any
time to add, reorder, or `status: skip` jobs.

`type: wait` jobs block on a list of `pids:` rather than running a command —
useful for sequencing across externally-launched processes.

## Usage

```bash
# Check status (does not require a daemon to be running)
python dabbawala.py --queue queue.yaml --status

# Start daemon
python dabbawala.py --queue queue.yaml --daemon

# Stop daemon (lets the current job finish)
python dabbawala.py --queue queue.yaml --stop

# Run in foreground (debugging)
python dabbawala.py --queue queue.yaml
```

## Notes

- Daemon log/PID are written next to the queue file as
  `<queue-stem>_runner.log` / `_runner.pid`. Multiple queue files = multiple
  independent daemons.
- The runner uses `subprocess.Popen(shell=True, cwd=project_root)`. Commands
  are interpreted by `/bin/sh`, so quoting is the caller's responsibility.
- `guard_pattern` is passed to `pgrep -f`; the runner waits until no other
  matching process (excluding itself) is running before starting a job.
- On crash/restart, any `running` job is reset to `pending` and re-tried.

## Requires

Python 3.10+ and `PyYAML`.
