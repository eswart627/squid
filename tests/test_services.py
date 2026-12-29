from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

from server.db.models import Job, JobAttempt, OutboxEvent
from server.services.job_service import claim_job, create_job, fail_job, heartbeat_job
from server.services.outbox_service import publish_pending_outbox_events
from server.services.recovery_service import LEASE_EXPIRED_ERROR, recover_expired_leases
from server.services.retry_service import calculate_backoff_seconds, requeue_due_retries


def test_create_job_writes_job_and_outbox_atomically() -> None:
    db = MagicMock()
    added = []
    db.add.side_effect = added.append
    create_job(db, "orders.generate_invoice", {"order_id": 1})
    assert len(added) == 2
    assert isinstance(added[0], Job)
    assert isinstance(added[1], OutboxEvent)
    assert added[1].job_id == added[0].id
    assert added[1].event_type == "job.dispatch"
    db.commit.assert_called_once()


def test_claim_job_records_attempt_and_lease_expiry() -> None:
    jid, ltok = uuid4(), uuid4()
    db = MagicMock()
    claimed = SimpleNamespace(
        id=jid,
        attempts=1,
        lease_token=ltok,
        lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=30),
    )
    db.execute.return_value.scalar_one_or_none.return_value = claimed
    job = claim_job(db, jid, "worker-1", stream_entry_id="1-0")
    assert job is claimed
    added_attempt = db.add.call_args.args[0]
    assert isinstance(added_attempt, JobAttempt)
    assert added_attempt.job_id == jid
    assert added_attempt.attempt_number == 1
    db.commit.assert_called_once()


def test_calculate_backoff_bounds_and_cap() -> None:
    for attempt, (lo, hi) in [
        (1, (1.0, 2.0)),
        (2, (2.0, 4.0)),
        (3, (4.0, 8.0)),
        (10, (30.0, 60.0)),
    ]:
        delay = calculate_backoff_seconds(attempt)
        assert lo <= delay <= hi


def test_fail_job_transitions_and_webhook_staging() -> None:
    jid, ltok = uuid4(), uuid4()
    db = MagicMock()
    running = SimpleNamespace(
        id=jid,
        task_name="orders.flaky",
        status="running",
        lease_token=ltok,
        lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=30),
        attempts=1,
        max_attempts=3,
        error=None,
        next_retry_at=None,
        completed_at=None,
        webhook_url="http://example.com/hook",
        result_key=None,
        result_size_bytes=None,
    )
    db.execute.return_value.scalar_one_or_none.return_value = running

    # Retryable with attempts left -> retry_wait, no webhook yet
    with patch("server.services.job_service.enqueue_webhook_delivery") as mock_wh:
        res = fail_job(db, jid, ltok, "temp", retryable=True)
    assert res.status == "retry_wait"
    assert res.next_retry_at is not None
    assert res.lease_expires_at is None
    mock_wh.assert_not_called()

    # Non-retryable -> failed immediately + job.failed webhook
    running.status = "running"
    with patch("server.services.job_service.enqueue_webhook_delivery") as mock_wh:
        res = fail_job(db, jid, ltok, "bad input", retryable=False)
    assert res.status == "failed"
    assert res.completed_at is not None
    mock_wh.assert_called_once_with(db, running, "job.failed")


def test_requeue_due_retries_writes_outbox_atomically() -> None:
    jid = uuid4()
    due = SimpleNamespace(
        id=jid,
        status="retry_wait",
        next_retry_at=datetime.now(timezone.utc),
        worker_id="w1",
        lease_token=uuid4(),
        lease_expires_at=datetime.now(timezone.utc),
        stream_entry_id="1-0",
    )
    db = MagicMock()
    added = []
    db.add.side_effect = added.append
    db.execute.return_value.scalars.return_value.all.return_value = [due]

    ids = requeue_due_retries(db)
    assert ids == [str(jid)]
    assert due.status == "queued"
    assert due.worker_id is None
    assert due.lease_token is None
    assert due.lease_expires_at is None
    assert len(added) == 1 and isinstance(added[0], OutboxEvent)
    db.commit.assert_called_once()


def test_recover_expired_leases_acks_after_commit() -> None:
    jid, ltok = uuid4(), uuid4()
    now = datetime.now(timezone.utc)
    expired = SimpleNamespace(
        id=jid,
        task_name="orders.slow",
        status="running",
        attempts=1,
        max_attempts=3,
        worker_id="dead",
        lease_token=ltok,
        lease_expires_at=now - timedelta(seconds=5),
        stream_entry_id="50-0",
        error=None,
        next_retry_at=None,
        completed_at=None,
        webhook_url=None,
        result_key=None,
        result_size_bytes=None,
    )
    order: list[str] = []
    db = MagicMock()
    db.execute.return_value.scalars.return_value.all.return_value = [expired]
    db.commit.side_effect = lambda: order.append("commit")

    with patch("server.services.recovery_service.ack_job", side_effect=lambda eid: order.append(f"ack:{eid}")):
        recover_expired_leases(db)
    assert expired.status == "retry_wait"
    assert expired.error == LEASE_EXPIRED_ERROR
    assert order == ["commit", "ack:50-0"]

    # Exhausted attempts -> failed + job.failed webhook
    expired.status = "running"
    expired.attempts = 3
    expired.lease_token = ltok
    expired.stream_entry_id = "51-0"
    with (
        patch("server.services.recovery_service.enqueue_webhook_delivery") as mock_wh,
        patch("server.services.recovery_service.ack_job") as mock_ack,
    ):
        recover_expired_leases(db)
    assert expired.status == "failed"
    mock_wh.assert_called_once_with(db, expired, "job.failed")
    mock_ack.assert_called_once_with("51-0")


def test_publish_pending_outbox_events_handles_redis_failure() -> None:
    ok_ev = SimpleNamespace(id=uuid4(), job_id=uuid4(), event_type="job.dispatch", published_at=None, publish_attempts=0, last_error=None)
    bad_ev = SimpleNamespace(id=uuid4(), job_id=uuid4(), event_type="job.dispatch", published_at=None, publish_attempts=0, last_error=None)
    db = MagicMock()
    db.execute.return_value.scalars.return_value.all.return_value = [ok_ev, bad_ev]

    def fake_dispatch(job_id: str) -> str:
        if job_id == str(bad_ev.job_id):
            raise ConnectionError("Redis offline")
        return "1-0"

    with patch("server.services.outbox_service.dispatch_job", side_effect=fake_dispatch):
        published = publish_pending_outbox_events(db)
    assert published == [str(ok_ev.id)]
    assert ok_ev.published_at is not None
    assert bad_ev.published_at is None
    assert bad_ev.publish_attempts == 1
    assert "Redis offline" in bad_ev.last_error


def test_heartbeat_job_commits_and_refreshes() -> None:
    jid, ltok = uuid4(), uuid4()
    db = MagicMock()
    job = SimpleNamespace(id=jid, lease_expires_at=datetime.now(timezone.utc))
    db.execute.return_value.scalar_one_or_none.return_value = job
    assert heartbeat_job(db, jid, ltok) is job
    db.commit.assert_called_once()
    db.refresh.assert_called_once_with(job)
