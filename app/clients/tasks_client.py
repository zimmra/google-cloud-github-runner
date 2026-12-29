"""
Cloud Tasks client: one provisioning task per workflow job, named by the job id.

The webhook enqueues instead of creating the VM itself, so it answers GitHub well inside the
10 second delivery timeout, a redelivery cannot provision twice (the task name is the job id),
and quota retries use delayed tasks. Adapted from upstream PR #95.
"""
from datetime import datetime, timedelta, timezone
import json
import logging
import os
import time

from google.api_core import exceptions as gapi_exceptions

logger = logging.getLogger(__name__)

# Allow the asynchronous GCE delete to finish before checking the released slot.
DELETE_DELAY_SECONDS = 25
CHECK_DELAY_SECONDS = 180
QUOTA_DELAYS = (15, 30, 60, 120)
# A template named gcp-shared-* serves a label that always-on self-hosted runners carry too. Its
# first task waits, so an idle one takes the job and the status check then creates no VM.
SHARED_TEMPLATE_PREFIX = 'gcp-shared-'
SHARED_DELAY_SECONDS = 30
TASK_NAME_PREFIX = 'job-'
PROVISION_PATH = '/tasks/provision'
# Longest a single attempt may run before Cloud Tasks retries it (max 30 min): an attempt waits on
# insert operations across zones and from Spot to on-demand. The Cloud Run request timeout must be
# at least this, or a retry could overlap an attempt that is still running.
DISPATCH_DEADLINE_SECONDS = 1800

_shared_client = None


class TasksClient:
    """Thin wrapper around google.cloud.tasks_v2 for the provisioning queue."""

    def __init__(self):
        # projects/<project>/locations/<region>/queues/<queue>; unset turns the handoff off.
        self.queue = os.environ.get('PROVISION_QUEUE', '').strip()
        self.manager_url = os.environ.get('MANAGER_URL', '').strip().rstrip('/')
        self.invoker_email = os.environ.get('PROVISION_INVOKER_EMAIL', '').strip()
        self._client = None

    @property
    def enabled(self):
        """True when the queue, the service URL and the task identity are all configured."""
        return bool(self.queue and self.manager_url and self.invoker_email)

    def _get_client(self):
        global _shared_client
        if self._client is None:
            if _shared_client is None:
                # Imported lazily: only needed when a queue is configured. One channel per process.
                from google.cloud import tasks_v2
                _shared_client = tasks_v2.CloudTasksClient()
            self._client = _shared_client
        return self._client

    @staticmethod
    def task_id_for(job_id):
        return f"{TASK_NAME_PREFIX}{job_id}"

    def enqueue_check(self, payload):
        """A distinct name per check makes retries safe even after Cloud Tasks tombstones job-<id>."""
        followup = {**payload, 'check': payload.get('check', 0) + 1}
        followup.pop('quota_attempt', None)
        return self.enqueue_provision(followup, payload['job_id'], payload.get('delivery_id'))

    @staticmethod
    def _task_name(job_id, check):
        name = TasksClient.task_id_for(job_id)
        return f"{name}-check-{check}" if check else name

    def enqueue_quota_retry(self, payload):
        """A deterministic successor per delivery generation, within the original retry window."""
        attempt = payload.get('quota_attempt', 0)
        delay = QUOTA_DELAYS[min(attempt, len(QUOTA_DELAYS) - 1)]
        now = int(time.time())
        # Tasks already in the queue at rollout have no deadline.
        deadline = payload.get('retry_until', now + self.retry_seconds)
        if now >= deadline:
            return 'expired'
        delay = min(delay, deadline - now)
        name = self._task_name(payload['job_id'], payload.get('check'))
        retry = {**payload, 'quota_attempt': attempt + 1, 'retry_until': deadline}
        return self._enqueue(f"{name}-quota-{attempt + 1}", retry, delay, payload.get('delivery_id'))

    @property
    def retry_seconds(self):
        return int(os.environ.get('PROVISION_RETRY_SECONDS', '3600'))

    def enqueue_release(self, runner):
        """One delayed capacity check per deleted VM, even on duplicate webhooks."""
        return self._enqueue(f"released-{runner}", {'released_runner': runner}, DELETE_DELAY_SECONDS)

    def enqueue_provision(self, payload, job_id, delivery_id=None):
        """
        Enqueue one provisioning task for ``job_id`` carrying ``payload`` (a JSON-serialisable dict).

        Returns:
            str: 'enqueued' when the task was created, 'duplicate' when a task for this job already
            exists (a redelivered webhook).

        Raises:
            RuntimeError: the queue is not configured.
            google.api_core.exceptions.GoogleAPICallError: Cloud Tasks refused the task.
        """
        task_id = self._task_name(job_id, payload.get('check'))
        if 'retry_until' not in payload:
            payload = {**payload, 'retry_until': int(time.time()) + self.retry_seconds}
        if payload.get('check'):
            delay = CHECK_DELAY_SECONDS
        elif str(payload.get('template_name', '')).startswith(SHARED_TEMPLATE_PREFIX):
            delay = SHARED_DELAY_SECONDS
        else:
            delay = 0
        return self._enqueue(task_id, payload, delay, delivery_id)

    def _enqueue(self, task_id, payload, delay, delivery_id=None):
        if not self.enabled:
            raise RuntimeError('PROVISION_QUEUE, MANAGER_URL and PROVISION_INVOKER_EMAIL must be set to enqueue')
        from google.cloud import tasks_v2
        from google.protobuf import duration_pb2
        schedule_time = datetime.now(timezone.utc) + timedelta(seconds=delay) if delay else None
        task = tasks_v2.Task(
            name=f"{self.queue}/tasks/{task_id}",
            schedule_time=schedule_time,
            dispatch_deadline=duration_pb2.Duration(seconds=DISPATCH_DEADLINE_SECONDS),
            http_request=tasks_v2.HttpRequest(
                http_method=tasks_v2.HttpMethod.POST,
                url=f"{self.manager_url}{PROVISION_PATH}",
                headers={'Content-Type': 'application/json'},
                body=json.dumps(payload).encode('utf-8'),
                oidc_token=tasks_v2.OidcToken(service_account_email=self.invoker_email, audience=self.manager_url),
            ),
        )
        job_id = payload.get('job_id')
        try:
            request = tasks_v2.CreateTaskRequest(parent=self.queue, task=task)
            if 'released_runner' in payload:
                # The signed completion webhook should never wait through client retries.
                self._get_client().create_task(request=request, retry=None, timeout=2)
                logger.info("Scheduled capacity check after deletion of %s", payload['released_runner'])
                return 'enqueued'
            created = self._get_client().create_task(request=request)
        except gapi_exceptions.AlreadyExists:
            logger.info("Task %s already exists, ignoring redelivery, delivery_id: %s", task_id, delivery_id)
            return 'duplicate'
        logger.info("Enqueued provisioning task %s for job %s, delivery_id: %s", created.name, job_id, delivery_id)
        return 'enqueued'
