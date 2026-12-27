import httpx

from squid import JobFailedError, SquidClient

SQUID_URL = "http://127.0.0.1:8000"
client = SquidClient(squid_url=SQUID_URL)

invoice_job_id = client.submit(
    task="orders.generate_invoice",
    payload={"order_id": 601},
)
email_job_id = client.submit(
    task="orders.send_email",
    payload={"to": "buyer@mail.com", "order_id": 502},
)
flaky_job_id = client.submit(
    task="orders.flaky_report",
    payload={"fail_times": 2},
)
bad_job_id = client.submit(
    task="orders.bad_input",
    payload={"order_id": -1},
)

print(f"Invoice result: {client.wait_for_result(invoice_job_id)}")
client.wait_for_result(email_job_id)
print(f"Email job: {client.get_job(email_job_id)}")

print(f"\nFlaky job ({flaky_job_id}) waiting through retries...")
print(f"Flaky result: {client.wait_for_result(flaky_job_id, timeout=30.0)}")
attempts = httpx.get(f"{SQUID_URL}/jobs/{flaky_job_id}/attempts").json()
print("Flaky attempts:")
for a in attempts:
    print(f"  #{a['attempt_number']} {a['status']} error={a['error']}")

print(f"\nBad input job ({bad_job_id}) should fail immediately on attempt 1...")
try:
    client.wait_for_result(bad_job_id)
except JobFailedError as exc:
    print(f"Failed permanently as expected: {exc}")
bad_attempts = httpx.get(f"{SQUID_URL}/jobs/{bad_job_id}/attempts").json()
print(f"Bad input attempt count: {len(bad_attempts)}")
