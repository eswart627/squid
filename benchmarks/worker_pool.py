"""Launch N independent Squid worker processes for load and chaos benchmarks."""

import argparse
import multiprocessing
import os
import signal
import sys
import time
from pathlib import Path

# Allow running directly as `python benchmarks/worker_pool.py` without PYTHONPATH=sdk.
SDK_PATH = str(Path(__file__).resolve().parent.parent / "sdk")
if SDK_PATH not in sys.path:
    sys.path.insert(0, SDK_PATH)

from squid import JobContext, Worker  # noqa: E402


def run_worker(squid_url: str, worker_id: str, poll_wait_seconds: int) -> None:
    worker = Worker(
        squid_url=squid_url,
        worker_id=worker_id,
        poll_wait_seconds=poll_wait_seconds,
    )

    @worker.task("bench.noop")
    def noop(_payload: dict) -> dict:
        return {"ok": True}

    @worker.task("bench.noop_none")
    def noop_none(_payload: dict) -> None:
        return None

    @worker.task("bench.sleep")
    def sleep_task(payload: dict) -> dict:
        ms = float(payload.get("sleep_ms", 200))
        time.sleep(ms / 1000.0)
        return {"slept_ms": ms}

    @worker.task("bench.slow")
    def slow_task(payload: dict, ctx: JobContext) -> dict:
        seconds = float(payload.get("sleep_seconds", 8))
        time.sleep(seconds)
        return {"slept_seconds": seconds, "job_id": ctx.job_id}

    worker.run()


def main() -> None:
    parser = argparse.ArgumentParser(description="Start a pool of Squid benchmark workers.")
    parser.add_argument("--squid-url", default="http://127.0.0.1:8000")
    parser.add_argument("--workers", type=int, default=5)
    parser.add_argument("--poll-wait", type=int, default=5)
    args = parser.parse_args()

    procs: list[multiprocessing.Process] = []
    for i in range(args.workers):
        wid = f"bench-w{i + 1}-{os.getpid()}"
        proc = multiprocessing.Process(
            target=run_worker,
            args=(args.squid_url, wid, args.poll_wait),
            daemon=True,
        )
        proc.start()
        procs.append(proc)

    print(f"Started {len(procs)} benchmark workers against {args.squid_url}. Press Ctrl+C to stop.")

    def _stop(_sig, _frame) -> None:
        for p in procs:
            if p.is_alive():
                p.terminate()
        sys.exit(0)

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    for p in procs:
        p.join()


if __name__ == "__main__":
    main()
