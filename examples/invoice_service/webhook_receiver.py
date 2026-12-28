import hashlib
import hmac
import os

from fastapi import FastAPI, Header, HTTPException, Request

# Must match WEBHOOK_SIGNING_SECRET in Squid's .env.
SECRET = os.environ.get("WEBHOOK_SIGNING_SECRET", "")

app = FastAPI(title="Example Customer Webhook Receiver")
seen_event_ids: set[str] = set()


@app.post("/webhooks/squid")
async def receive_webhook(
    request: Request,
    x_squid_event_id: str = Header(...),
    x_squid_event: str = Header(...),
    x_squid_timestamp: str = Header(...),
    x_squid_signature: str = Header(...),
) -> dict[str, str]:
    raw_body = await request.body()
    if not SECRET:
        raise HTTPException(
            status_code=500,
            detail="Set WEBHOOK_SIGNING_SECRET env var before running receiver",
        )

    expected = hmac.new(
        SECRET.encode("utf-8"),
        f"{x_squid_timestamp}.".encode("utf-8") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(f"sha256={expected}", x_squid_signature):
        raise HTTPException(status_code=401, detail="Invalid webhook signature")

    if x_squid_event_id in seen_event_ids:
        print(f"[duplicate ignored] event_id={x_squid_event_id}")
        return {"status": "duplicate"}

    seen_event_ids.add(x_squid_event_id)
    print(f"[verified] {x_squid_event} event_id={x_squid_event_id} body={raw_body.decode()}")
    return {"status": "received"}
