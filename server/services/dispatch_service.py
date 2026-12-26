from server.queue.redis_streams import enqueue_job


def dispatch_job(job_id: str) -> str:
    """Dispatch a persisted job ID to the message transport queue.

    Keeping this in its own service makes it easy to swap direct dispatch
    for a transactional outbox dispatcher in Stage 9.
    """
    return enqueue_job(job_id)
