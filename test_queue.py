import unittest

from queue_store import JobQueue


class FakeClock:
    def __init__(self, start=0.0):
        self.t = start

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


class TestJobQueue(unittest.TestCase):
    def test_enqueue_dequeue_and_complete(self):
        clock = FakeClock()
        q = JobQueue(base_delay=2.0, clock=clock)
        job = q.enqueue("send_email", {"to": "a@example.com"})

        picked = q.dequeue()
        self.assertEqual(picked.id, job.id)
        self.assertEqual(picked.status, "running")
        self.assertEqual(picked.attempts, 1)

        q.mark_completed(job.id)
        self.assertEqual(job.status, "completed")
        self.assertIsNone(q.dequeue())

    def test_exponential_backoff_and_dead_letter(self):
        clock = FakeClock()
        q = JobQueue(base_delay=2.0, clock=clock)
        job = q.enqueue("export_pdf", max_attempts=3)

        q.dequeue()
        q.mark_failed(job.id, "timeout 1")
        self.assertEqual(job.status, "pending")
        self.assertAlmostEqual(job.run_at, 2.0)
        self.assertIsNone(q.dequeue())

        clock.advance(2.0)
        q.dequeue()
        q.mark_failed(job.id, "timeout 2")
        self.assertAlmostEqual(job.run_at, 6.0)

        clock.advance(4.0)
        q.dequeue()
        q.mark_failed(job.id, "timeout 3")
        self.assertEqual(job.status, "dead")
        self.assertEqual(len(q.dead_letters()), 1)

    def test_retry_dead_resets_job(self):
        clock = FakeClock()
        q = JobQueue(base_delay=1.0, clock=clock)
        job = q.enqueue("sync", max_attempts=1)

        q.dequeue()
        q.mark_failed(job.id, "boom")
        self.assertEqual(job.status, "dead")

        q.retry_dead(job.id)
        self.assertEqual(job.status, "pending")
        self.assertEqual(job.attempts, 0)
        self.assertIsNone(job.last_error)
        self.assertEqual(q.dequeue().id, job.id)


if __name__ == "__main__":
    unittest.main()
