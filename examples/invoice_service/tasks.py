from squid import Worker

worker = Worker(
    squid_url="http://127.0.0.1:8000",
    redis_url="redis://localhost:6379/0",
)


@worker.task("orders.generate_invoice")
def generate_invoice(payload: dict) -> dict:
    order_id = payload["order_id"]
    print(f"Generating invoice for order {order_id}...")
    return {"invoice_id": f"INV-{order_id}", "status": "generated"}


if __name__ == "__main__":
    worker.run()
