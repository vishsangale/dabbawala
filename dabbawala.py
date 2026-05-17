#!/usr/bin/env python3
"""
Generic experiment queue runner — persistent background service.

A project-agnostic job queue. Jobs live in a YAML file, the runner picks
the next ``pending`` one, runs it as a shell command from that job's
project root, and updates the YAML file on disk. The queue file can be
edited at any time to add, reorder, or skip jobs.

Queue file schema:

    defaults:                       # optional — applied to every job that
      project_root: /path/...        # doesn't override these fields itself
      guard_pattern: "run.py"        # pgrep -f regex; empty = no GPU guard
    jobs:
      - id: my_job
        command: venv/bin/python ...
        # optional per-job overrides:
        project_root: /other/project
        guard_pattern: "train.py"

Usage:
    python dabbawala.py --queue /path/to/queue.yaml                 # foreground
    python dabbawala.py --queue /path/to/queue.yaml --daemon        # background
    python dabbawala.py --queue /path/to/queue.yaml --status        # check
    python dabbawala.py --queue /path/to/queue.yaml --stop          # stop daemon

Daemon state (log + PID) is written next to the queue file as
``<queue-stem>_runner.log`` and ``<queue-stem>_runner.pid``.
"""

import argparse
import datetime
import os
import subprocess
import sys
import time
from pathlib import Path

import yaml

POLL_INTERVAL = 30   # seconds between idle checks / GPU-busy checks


# ---------------------------------------------------------------------------
# Queue I/O
# ---------------------------------------------------------------------------

def load_queue(path: Path) -> dict:
    with open(path) as f:
        data = yaml.safe_load(f) or {}
    data.setdefault("defaults", {})
    data.setdefault("jobs", [])
    return data


def save_queue(data: dict, path: Path) -> None:
    with open(path, "w") as f:
        yaml.dump(data, f, default_flow_style=False, sort_keys=False, allow_unicode=True)


def job_field(job: dict, defaults: dict, key: str, fallback=None):
    """Per-job value, falling back to defaults block, then `fallback`."""
    if key in job and job[key] is not None:
        return job[key]
    if key in defaults and defaults[key] is not None:
        return defaults[key]
    return fallback


# ---------------------------------------------------------------------------
# Process guard — wait for any other matching process to finish
# ---------------------------------------------------------------------------

def matching_pids(pattern: str) -> list[int]:
    """Return PIDs matching ``pgrep -f <pattern>``, excluding ourselves."""
    if not pattern:
        return []
    our_pid = os.getpid()
    try:
        result = subprocess.run(
            ["pgrep", "-f", pattern], capture_output=True, text=True
        )
        pids = [int(p) for p in result.stdout.split() if p.strip()]
        return [p for p in pids if p != our_pid]
    except Exception:
        return []


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def wait_for_processes(pattern: str, log) -> None:
    """Block until no process matching ``pattern`` is running."""
    pids = matching_pids(pattern)
    if not pids:
        return
    _log(log, f"Waiting for existing processes matching '{pattern}': {pids}")
    while True:
        time.sleep(POLL_INTERVAL)
        pids = [p for p in pids if pid_alive(p)]
        if not pids:
            _log(log, "All guarded processes finished — proceeding.")
            return
        _log(log, f"Still waiting for PIDs {pids}...")


# ---------------------------------------------------------------------------
# Status display
# ---------------------------------------------------------------------------

def status_line(job: dict) -> str:
    status = job.get("status", "pending")
    icon = {"pending": "⏳", "running": "🔄", "done": "✅",
            "failed": "❌", "skip": "⏭️"}.get(status, "?")
    started  = f"  started: {job['started']}"   if "started"  in job else ""
    finished = f"  finished: {job['finished']}" if "finished" in job else ""
    return f"  {icon} [{status:8s}] {job['id']}{started}{finished}"


def print_status(queue_path: Path, pid_file: Path, log_file: Path) -> None:
    data = load_queue(queue_path)
    jobs = data["jobs"]
    if not jobs:
        print("Queue is empty.")
        return
    print(f"\nQueue: {queue_path}  ({len(jobs)} jobs)")
    print("-" * 60)
    for job in jobs:
        print(status_line(job))
    pending = sum(1 for j in jobs if j.get("status", "pending") == "pending")
    running = sum(1 for j in jobs if j.get("status") == "running")
    done    = sum(1 for j in jobs if j.get("status") == "done")
    failed  = sum(1 for j in jobs if j.get("status") == "failed")
    print("-" * 60)
    print(f"  pending={pending}  running={running}  done={done}  failed={failed}")
    if pid_file.exists():
        pid = pid_file.read_text().strip()
        try:
            os.kill(int(pid), 0)
            print(f"  daemon running (PID {pid})  log: {log_file}")
        except OSError:
            print(f"  daemon NOT running (stale PID file: {pid})")
    else:
        # No PID file -- foreground runner won't have written one. Scan for it.
        pids = matching_pids(f"dabbawala.py.*--queue {queue_path}")
        if pids:
            print(f"  runner active in foreground (PID {pids[0]}, no PID file)")
        else:
            print("  daemon not started")
    print()


# ---------------------------------------------------------------------------
# Core runner
# ---------------------------------------------------------------------------

def next_pending(data: dict):
    for i, job in enumerate(data["jobs"]):
        if job.get("status", "pending") == "pending":
            return i, job
    return None, None


def mark(data: dict, idx: int, status: str, **extra) -> None:
    data["jobs"][idx]["status"] = status
    data["jobs"][idx].update(extra)


def run_job(job: dict, project_root: Path, log) -> bool:
    """Run a job. For type=wait jobs, waits for listed PIDs to exit."""
    if job.get("type") == "wait":
        pids = [int(p) for p in job.get("pids", [])]
        alive = [p for p in pids if pid_alive(p)]
        if not alive:
            _log(log, f"Wait job '{job['id']}': all PIDs already gone.")
            return True
        _log(log, f"Wait job '{job['id']}': waiting for PIDs {alive}...")
        while True:
            time.sleep(POLL_INTERVAL)
            alive = [p for p in alive if pid_alive(p)]
            if not alive:
                _log(log, f"Wait job '{job['id']}': all PIDs finished.")
                return True
            _log(log, f"Still waiting for PIDs {alive}...")

    cmd = " ".join(job["command"].split())

    _log(log, f"{'='*60}")
    _log(log, f"Starting: {job['id']}")
    _log(log, f"Command:  {cmd}")
    _log(log, f"CWD:      {project_root}")
    _log(log, f"{'='*60}")

    process = subprocess.Popen(
        cmd, shell=True, cwd=project_root,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )

    if process.stdout:
        for line in iter(process.stdout.readline, ""):
            _log(log, line.rstrip())

    process.wait()
    if process.returncode != 0:
        _log(log, f"Subprocess failed with return code {process.returncode}")
    return process.returncode == 0


def runner(queue_path: Path, log) -> None:
    _log(log, f"Queue runner started. Watching: {queue_path}")
    _log(log, "Edit the queue file at any time to add/reorder/skip jobs.")

    try:
        while True:
            # Reset stale 'running' entries from a previous crash
            data = load_queue(queue_path)
            for j in data["jobs"]:
                if j.get("status") == "running":
                    _log(log, f"Stale 'running' job found: {j['id']} — resetting to pending.")
                    j["status"] = "pending"
            save_queue(data, queue_path)

            data = load_queue(queue_path)
            idx, job = next_pending(data)

            if idx is None:
                _log(log, f"No pending jobs. Sleeping {POLL_INTERVAL}s...")
                time.sleep(POLL_INTERVAL)
                continue

            defaults = data.get("defaults", {})
            project_root_str = job_field(job, defaults, "project_root")
            if not project_root_str:
                _log(log, f"Job '{job['id']}' missing project_root (no defaults either) — marking failed.")
                mark(data, idx, "failed", finished=_now_full(),
                     error="missing project_root")
                save_queue(data, queue_path)
                continue
            project_root = Path(project_root_str).expanduser().resolve()
            if not project_root.is_dir():
                _log(log, f"Job '{job['id']}' project_root not a directory: {project_root} — marking failed.")
                mark(data, idx, "failed", finished=_now_full(),
                     error=f"project_root not a directory: {project_root}")
                save_queue(data, queue_path)
                continue

            guard_pattern = job_field(job, defaults, "guard_pattern", "") or ""
            wait_for_processes(guard_pattern, log)

            data = load_queue(queue_path)
            idx, job = next_pending(data)
            if idx is None:
                continue

            started = _now_full()
            mark(data, idx, "running", started=started)
            save_queue(data, queue_path)

            success = run_job(job, project_root, log)

            data = load_queue(queue_path)
            finished = _now_full()
            for i, j in enumerate(data["jobs"]):
                if j["id"] == job["id"] and j.get("status") == "running":
                    idx = i
                    break

            new_status = "done" if success else "failed"
            mark(data, idx, new_status, finished=finished)
            save_queue(data, queue_path)
            _log(log, f"Job '{job['id']}' {new_status.upper()}.")

    except KeyboardInterrupt:
        _log(log, "KeyboardInterrupt — runner stopped.")
        _log(log, "Any 'running' job will be reset to 'pending' on next start.")


# ---------------------------------------------------------------------------
# Daemon
# ---------------------------------------------------------------------------

def daemonize(queue_path: Path, pid_file: Path, log_file: Path) -> None:
    """Fork into background, redirect output to log file."""
    if pid_file.exists():
        pid = int(pid_file.read_text().strip())
        try:
            os.kill(pid, 0)
            print(f"Daemon already running (PID {pid}). Use --status to check.")
            return
        except OSError:
            pass  # stale PID file

    pid = os.fork()
    if pid > 0:
        pid_file.write_text(str(pid))
        print(f"Queue runner started as daemon (PID {pid})")
        print(f"Log:    {log_file}")
        print(f"Status: python {Path(__file__).resolve()} --queue {queue_path} --status")
        sys.exit(0)

    os.setsid()
    sys.stdin = open(os.devnull, "r")
    log = open(log_file, "a", buffering=1)
    sys.stdout = log
    sys.stderr = log

    pid_file.write_text(str(os.getpid()))

    try:
        runner(queue_path, log)
    finally:
        pid_file.unlink(missing_ok=True)


def stop_daemon(pid_file: Path) -> None:
    if not pid_file.exists():
        print("No daemon PID file found — not running?")
        return
    pid = int(pid_file.read_text().strip())
    try:
        os.kill(pid, 15)  # SIGTERM
        print(f"Sent SIGTERM to daemon (PID {pid}).")
        print("It will stop after the current job finishes.")
    except OSError:
        print(f"No process at PID {pid} — cleaning up stale PID file.")
        pid_file.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# Logging helpers
# ---------------------------------------------------------------------------

def _now() -> str:
    return datetime.datetime.now().strftime("%H:%M:%S")

def _now_full() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def _log(log, msg: str) -> None:
    line = f"[{_now()}] {msg}"
    print(line, flush=True)
    if log is not None and log is not sys.stdout:
        log.write(line + "\n")
        log.flush()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Generic experiment queue runner")
    parser.add_argument("--queue", type=Path, required=True,
                        help="Path to queue YAML file (required)")
    parser.add_argument("--status", action="store_true", help="Print queue status and exit")
    parser.add_argument("--daemon", action="store_true", help="Run as background daemon")
    parser.add_argument("--stop",   action="store_true", help="Stop the background daemon")
    args = parser.parse_args()

    if not args.queue.exists():
        print(f"Queue file not found: {args.queue}")
        sys.exit(1)

    queue_path = args.queue.resolve()
    pid_file = queue_path.with_name(queue_path.stem + "_runner.pid")
    log_file = queue_path.with_name(queue_path.stem + "_runner.log")

    if args.status:
        print_status(queue_path, pid_file, log_file)
    elif args.stop:
        stop_daemon(pid_file)
    elif args.daemon:
        daemonize(queue_path, pid_file, log_file)
    else:
        runner(queue_path, log=None)


if __name__ == "__main__":
    main()
