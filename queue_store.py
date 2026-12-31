from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field


@dataclass
class Job:
    name: str
    payload: dict
    id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    status: str = "pending"
    attempts: int = 0
    max_attempts: int = 3
    run_at: float = 0.0
    last_error: str | None = None


class JobQueue:
    """In-memory job queue with exponential backoff and a dead-letter queue."""

    def __init__(self, base_delay=1.0, clock=time.monotonic):
        if base_delay <= 0:
            raise ValueError("base_delay must be positive")
        self.base_delay = float(base_delay)
        self._clock = clock
        self._jobs: dict[str, Job] = {}

    def enqueue(self, name, payload=None, max_attempts=3, delay=0.0):
        now = self._clock()
        job = Job(
            name=name,
            payload=payload or {},
            max_attempts=max_attempts,
            run_at=now + max(0.0, delay),
        )
        self._jobs[job.id] = job
        return job

    def dequeue(self):
        now = self._clock()
        ready = [j for j in self._jobs.values() if j.status == "pending" and j.run_at <= now]
        if not ready:
            return None
        ready.sort(key=lambda j: j.run_at)
        job = ready[0]
        job.status = "running"
        job.attempts += 1
        return job

    def mark_completed(self, job_id):
        job = self._jobs[job_id]
        job.status = "completed"
        job.last_error = None
        return job

    def mark_failed(self, job_id, error):
        job = self._jobs[job_id]
        job.last_error = str(error)
        if job.attempts >= job.max_attempts:
            job.status = "dead"
        else:
            backoff = self.base_delay * (2 ** (job.attempts - 1))
            job.status = "pending"
            job.run_at = self._clock() + backoff
        return job

    def dead_letters(self):
        return [j for j in self._jobs.values() if j.status == "dead"]

    def retry_dead(self, job_id):
        job = self._jobs[job_id]
        if job.status != "dead":
            raise ValueError(f"job {job_id} is not in the dead-letter queue")
        job.status = "pending"
        job.attempts = 0
        job.run_at = self._clock()
        job.last_error = None
        return job
