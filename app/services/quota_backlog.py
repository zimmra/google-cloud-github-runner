"""Best-effort acceleration of existing Cloud Tasks retries within one manager worker."""
from collections import OrderedDict
import logging
import threading
import time

from app.clients.gcloud_client import QuotaExceededError

logger = logging.getLogger(__name__)

# Longer than the queue's 120s maximum backoff. Losing a hint only costs the early retry.
HINT_TTL = 180
MAX_HINTS = 256


def pool_key(template, org, repo):
    return (template, 'org', org.lower()) if org else (template, 'repo', repo.lower())


class AttemptInProgress(Exception):
    """An ordinary retry and a completion arrived for the same job."""


class QuotaBacklog:
    """Remember validated attempts that failed on quota. Cloud Tasks still owns every retry."""

    def __init__(self):
        self._lock = threading.Lock()
        self._pending = OrderedDict()
        self._releases = OrderedDict()
        self._active = set()

    def _prune(self):
        now = time.monotonic()
        for entries in (self._pending, self._releases):
            while entries and next(iter(entries.values()))[0] <= now:
                entries.popitem(last=False)

    @staticmethod
    def _add(entries, key, value):
        entries[key] = (time.monotonic() + HINT_TTL, value)
        entries.move_to_end(key)
        if len(entries) > MAX_HINTS:
            entries.popitem(last=False)

    def attempt(self, payload, provision):
        """Ordinary delivery supersedes any hint for this job, even after cancellation."""
        job = payload['job_id']
        with self._lock:
            if job in self._active:
                raise AttemptInProgress
            self._pending.pop(job, None)
            self._active.add(job)
        return self._run(payload, provision)

    def _run(self, payload, provision):
        job = payload['job_id']
        blocked = False
        try:
            return provision(payload)
        except QuotaExceededError:
            blocked = True
            raise
        finally:
            with self._lock:
                self._active.remove(job)
                if blocked:
                    self._prune()
                    pool = pool_key(payload['template_name'], payload.get('org_name'), payload['repo_name'])
                    self._add(self._pending, job, (pool, payload.copy()))

    def release(self, runner, labels, org, repo):
        """Bind a deletion to its registration scope. The task carries only the VM name."""
        if not (org or repo):
            return False
        with self._lock:
            self._prune()
            if runner in self._releases:
                return False
            for _, (pool, _) in self._pending.values():
                if pool[0] in labels and pool == pool_key(pool[0], org, repo):
                    self._add(self._releases, runner, pool)
                    return True
        return False

    def wake(self, runner, provision):
        """Consume the release once. A retry that already ran has removed its own hint."""
        with self._lock:
            self._prune()
            release = self._releases.pop(runner, None)
            if not release:
                return None
            for job, (_, (pool, payload)) in self._pending.items():
                if pool == release[1]:
                    break
            else:
                return None
            del self._pending[job]
            self._active.add(job)

        logger.info("Retrying quota-blocked job %s after deletion of %s", job, runner)
        return self._run(payload, provision)


backlog = QuotaBacklog()
