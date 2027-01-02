"""Chaos test: SIGKILL (kill -9) a worker mid-task and measure Squid recovery time."""

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent


def spawn_worker(squid_url: str, worker_id: str) -> subprocess.Popen:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "sdk")
    code = (
        "import time\n"
        "from squid import JobContext, Worker\n"
        f"w = Worker(squid_url={squid_url!r}, worker_id={worker_id!r}, poll_wait_seconds=2)\n"
        "@w.task('chaos.slow')\n"
        "def slow(payload: dict, ctx: JobContext) -> dict:\n"
        "    time.sleep(float(payload.get('sleep_seconds', 6)))\n"
        "    return {'ok': True, 'job_id': ctx.job_id}\n"
        "w.run()\n"
    )
    return subprocess.Popen([sys.executable, "-c", code], env=env)


def main() -> None:
    parser = argparse.ArgumentParser(description="SIGKILL a Squid worker mid-task and measure recovery.")
    parser.add_argument("--squid-url", default="http://127.0.0.1:8000")
    parser.add_argument("--sleep-seconds", type=float, default=6.0)
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args()
    squid_url = args.squid_url.rstrip("/")

    w1 = spawn_worker(squid_url, "chaos-worker-1")
    w2: subprocess.Popen | None = None
    try:
        with httpx.Client(timeout=10.0) as client:
            resp = client.post(
                f"{squid_url}/jobs",
                json={
                    "task": "chaos.slow",
                    "payload": {"sleep_seconds": args.sleep_seconds},
                    "max_attempts": 3,
                },
            )
            resp.raise_for_status()
            job_id = resp.json()["job_id"]
            print(f"Submitted chaos job {job_id}. Waiting for worker-1 to claim...")

            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                state = client.get(f"{squid_url}/jobs/{job_id}").json()
                if state["status"] == "running":
                    break
                time.sleep(0.2)
            else:
                raise RuntimeError("Job never reached 'running' state")

            time.sleep(1.0)  # Let worker-1 get partway into the task.
            t_kill = time.monotonic()
            os.kill(w1.pid, signal.SIGKILL)
            w1.wait(timeout=5)
            print(f"Sent SIGKILL (kill -9) to worker-1 (pid={w1.pid}). Starting worker-2...")

            w2 = spawn_worker(squid_url, "chaos-worker-2")

            deadline = time.monotonic() + args.timeout
            final_state = None
            while time.monotonic() < deadline:
                state = client.get(f"{squid_url}/jobs/{job_id}").json()
                if state["status"] in ("succeeded", "failed"):
                    final_state = state
                    break
                time.sleep(0.5)

            if final_state is None:
                raise TimeoutError(f"Job {job_id} did not recover within {args.timeout}s")

            recovery_elapsed = time.monotonic() - t_kill
            attempts = client.get(f"{squid_url}/jobs/{job_id}/attempts").json()
            print("\n=== Squid SIGKILL Recovery Results ===")
            print(f"Final status           : {final_state['status']}")
            print(f"Total attempts         : {len(attempts)}")
            print(f"Kill -> completion (s) : {recovery_elapsed:.2f}s (includes {args.sleep_seconds:.1f}s task runtime)")
            for a in attempts:
                print(f"  #{a['attempt_number']} worker={a['worker_id']} status={a['status']} error={a['error']}")
    finally:
        for p in (w1, w2):
            if p is not None and p.poll() is None:
                p.terminate()
                p.wait(timeout=5)


if __name__ == "__main__":
    main()
