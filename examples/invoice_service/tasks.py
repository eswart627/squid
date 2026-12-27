import time

from squid import JobContext, NonRetryableError, Worker

# Only squid_url is needed! No Redis credentials, no S3 keys, no boto3.
worker = Worker(squid_url="http://127.0.0.1:8000")

# Tracks in-memory failure counts per job_id purely for testing Stage 7 retries.
_flaky_counts: dict[str, int] = {}


@worker.task("orders.generate_invoice")
def generate_invoice(payload: dict) -> dict:
    order_id = payload["order_id"]
    print(f"Generating invoice for order {order_id}...")
    return {"invoice_id": f"INV-{order_id}", "status": "generated"}


@worker.task("orders.send_email")
def send_email(payload: dict) -> None:
    to = payload["to"]
    order_id = payload["order_id"]
    print(f"Sending email for order {order_id} to {to} ")


@worker.task("orders.flaky_report")
def flaky_report(payload: dict, ctx: JobContext) -> dict:
    fail_times = payload.get("fail_times", 2)
    seen = _flaky_counts.get(ctx.job_id, 0) + 1
    _flaky_counts[ctx.job_id] = seen
    if seen <= fail_times:
        raise RuntimeError(f"Temporary glitch on attempt {seen}")
    print(f"Flaky report succeeded on attempt {seen}!")
    return {"report": "ok", "attempts_taken": seen}


@worker.task("orders.bad_input")
def bad_input(payload: dict) -> dict:
    raise NonRetryableError(f"Permanent bad payload: {payload}")


@worker.task("orders.slow_task")
def slow_task(payload: dict, ctx: JobContext) -> dict:
    seconds = float(payload.get("sleep_seconds", 12))
    print(f"[job {ctx.job_id}] Slow task sleeping for {seconds}s...")
    time.sleep(seconds)
    print(f"[job {ctx.job_id}] Slow task finished!")
    return {"slept_seconds": seconds, "job_id": ctx.job_id}


if __name__ == "__main__":
    worker.run()
