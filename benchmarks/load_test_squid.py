"""Load test for Squid: measures submit latency, throughput, E2E latency, and reliability."""

import argparse
import asyncio
import math
import os
import platform
import time
from datetime import datetime

import httpx


def percentile(values: list[float], p: float) -> float:
    """Return the p-th percentile (0–100) from a non-empty list of floats."""
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((p / 100.0) * len(ordered)) - 1))
    return ordered[idx]


def parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


async def submit_batch(
    squid_url: str,
    task: str,
    payload: dict,
    count: int,
    concurrency: int,
) -> tuple[list[str], list[float], int]:
    sem = asyncio.Semaphore(concurrency)
    job_ids: list[str] = []
    latencies_ms: list[float] = []
    errors = 0

    async with httpx.AsyncClient(timeout=30.0) as client:
        async def _submit_one() -> None:
            nonlocal errors
            async with sem:
                t0 = time.perf_counter()
                try:
                    resp = await client.post(
                        f"{squid_url}/jobs",
                        json={"task": task, "payload": payload},
                    )
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    if resp.status_code == 202:
                        job_ids.append(resp.json()["job_id"])
                        latencies_ms.append(elapsed_ms)
                    else:
                        errors += 1
                except httpx.RequestError:
                    errors += 1

        await asyncio.gather(*[_submit_one() for _ in range(count)])

    return job_ids, latencies_ms, errors


async def wait_for_all(
    squid_url: str,
    job_ids: list[str],
    timeout_seconds: float,
) -> tuple[dict[str, dict], float]:
    remaining = set(job_ids)
    finished: dict[str, dict] = {}
    deadline = time.monotonic() + timeout_seconds
    t_start = time.monotonic()
    sem = asyncio.Semaphore(40)

    async with httpx.AsyncClient(timeout=15.0) as client:
        while remaining and time.monotonic() < deadline:
            async def _check(jid: str) -> None:
                async with sem:
                    try:
                        resp = await client.get(f"{squid_url}/jobs/{jid}")
                    except httpx.RequestError:
                        return
                    if resp.status_code == 200:
                        data = resp.json()
                        if data["status"] in ("succeeded", "failed"):
                            finished[jid] = data
                            remaining.discard(jid)

            await asyncio.gather(*[_check(jid) for jid in list(remaining)])
            if remaining:
                await asyncio.sleep(0.25)

    return finished, time.monotonic() - t_start


async def run_benchmark(args: argparse.Namespace) -> None:
    squid_url = args.squid_url.rstrip("/")
    payload = {"sleep_ms": args.sleep_ms} if args.task == "bench.sleep" else {}

    print(
        f"Environment: {platform.system()} {platform.release()} | "
        f"CPUs={os.cpu_count()} | Python={platform.python_version()}"
    )
    print(
        f"Scenario: task={args.task} jobs={args.jobs} warmup={args.warmup} "
        f"submit_concurrency={args.submit_concurrency}"
    )

    if args.warmup > 0:
        print(f"Running warmup ({args.warmup} jobs)...")
        w_ids, _, w_errs = await submit_batch(
            squid_url, args.task, payload, args.warmup, args.submit_concurrency
        )
        if w_errs:
            print(f"  Warning: {w_errs} warmup submit errors")
        await wait_for_all(squid_url, w_ids, timeout_seconds=args.timeout)

    print(f"Submitting {args.jobs} jobs...")
    t_wall_start = time.monotonic()
    job_ids, submit_ms, submit_errors = await submit_batch(
        squid_url, args.task, payload, args.jobs, args.submit_concurrency
    )
    submit_wall = time.monotonic() - t_wall_start

    print(f"Waiting for {len(job_ids)} jobs to finish (timeout={args.timeout}s)...")
    finished, _ = await wait_for_all(squid_url, job_ids, timeout_seconds=args.timeout)
    total_wall = time.monotonic() - t_wall_start

    succeeded = sum(1 for j in finished.values() if j["status"] == "succeeded")
    failed = sum(1 for j in finished.values() if j["status"] == "failed")
    stuck = len(job_ids) - len(finished)
    e2e_ms = [
        (parse_iso(j["completed_at"]) - parse_iso(j["created_at"])).total_seconds() * 1000.0
        for j in finished.values()
        if j.get("completed_at") and j.get("created_at")
    ]
    throughput = succeeded / total_wall if total_wall > 0 else 0.0

    print("\n=== Squid Load Test Results ===")
    print(f"Submitted OK      : {len(job_ids)} / {args.jobs} (errors: {submit_errors}, wall: {submit_wall:.2f}s)")
    print(f"Completed         : succeeded={succeeded}, failed={failed}, stuck/lost={stuck}")
    print(f"Total wall time   : {total_wall:.2f}s")
    print(f"Throughput        : {throughput:.2f} jobs/sec")
    print(
        f"Submit latency ms : p50={percentile(submit_ms, 50):.1f} | "
        f"p95={percentile(submit_ms, 95):.1f} | p99={percentile(submit_ms, 99):.1f}"
    )
    print(
        f"E2E latency ms    : p50={percentile(e2e_ms, 50):.1f} | "
        f"p95={percentile(e2e_ms, 95):.1f} | p99={percentile(e2e_ms, 99):.1f}"
    )
    print("\nMarkdown row:")
    print(
        f"| `{args.task}` | {args.jobs} | <workers> | {throughput:.2f} | "
        f"{percentile(submit_ms, 50):.1f} / {percentile(submit_ms, 95):.1f} / {percentile(submit_ms, 99):.1f} | "
        f"{percentile(e2e_ms, 50):.1f} / {percentile(e2e_ms, 95):.1f} / {percentile(e2e_ms, 99):.1f} | "
        f"{stuck + submit_errors} |"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a Squid load benchmark.")
    parser.add_argument("--squid-url", default="http://127.0.0.1:8000")
    parser.add_argument("--task", default="bench.noop", choices=["bench.noop", "bench.noop_none", "bench.sleep"])
    parser.add_argument("--sleep-ms", type=float, default=200.0)
    parser.add_argument("--jobs", type=int, default=500)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--submit-concurrency", type=int, default=50)
    parser.add_argument("--timeout", type=float, default=180.0)
    asyncio.run(run_benchmark(parser.parse_args()))


if __name__ == "__main__":
    main()
