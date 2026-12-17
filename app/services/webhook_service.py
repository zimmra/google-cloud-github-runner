"""
Service for processing webhook events.
"""
import concurrent.futures
import logging
import os
import re
import threading
from app.clients import GitHubClient, GCloudClient, TasksClient

logger = logging.getLogger(__name__)

REPO_URL_PATTERN = re.compile(r'^https://github\.com/[\w\-\.]+/[\w\-\.]+$')
OWNER_URL_PATTERN = re.compile(r'^https://github\.com/[\w\-\.]+$')
REPO_NAME_PATTERN = re.compile(r'^[\w\-\.]+/[\w\-\.]+$')

# With a Cloud Tasks queue configured (PROVISION_QUEUE) the webhook only enqueues one task per job
# and the task creates the VM (see provision_from_task). Otherwise:
# With ASYNC_PROVISIONING=true the webhook answers GitHub at once and creates the runner VM in a
# background thread. Creating a VM now waits for the insert operation (and may fall back across
# zones), which takes longer than GitHub's 10 second webhook timeout. Cloud Run must then keep
# CPU allocated outside requests (cpu_idle = false), or the background work is throttled.
ASYNC_PROVISIONING_ENV = 'ASYNC_PROVISIONING'
PROVISIONING_WORKERS_ENV = 'PROVISIONING_WORKERS'
DEFAULT_PROVISIONING_WORKERS = 8

_executor = None
_executor_lock = threading.Lock()


def async_provisioning_enabled():
    """True when queued jobs are provisioned in the background."""
    return os.environ.get(ASYNC_PROVISIONING_ENV, 'false').lower() == 'true'


def _provisioning_executor():
    """The process-wide thread pool that creates runner VMs in the background."""
    global _executor
    with _executor_lock:
        if _executor is None:
            workers = int(os.environ.get(PROVISIONING_WORKERS_ENV, DEFAULT_PROVISIONING_WORKERS))
            _executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=workers, thread_name_prefix='provision'
            )
        return _executor


class WebhookService:
    """Service to process GitHub webhook payloads and trigger runner lifecycle actions."""

    def __init__(self):
        """Initialize WebhookService with API clients."""
        self.github_client = GitHubClient()
        self.gcloud_client = GCloudClient()
        self.tasks_client = TasksClient()

    def _validate_payload(self, payload):
        """Validate webhook payload structure and content."""
        if not isinstance(payload, dict):
            raise ValueError("Payload must be a dictionary")

        action = payload.get('action')
        if not action or not isinstance(action, str):
            raise ValueError("Invalid or missing action field")

        workflow_job = payload.get('workflow_job', {})
        if not isinstance(workflow_job, dict):
            raise ValueError("Invalid workflow_job field")

        repository = payload.get('repository', {})
        if not isinstance(repository, dict):
            raise ValueError("Invalid repository field")

        # Validate URL formats
        repo_url = repository.get('html_url', '')
        if repo_url and not re.match(r'^https://github\.com/[\w\-\.]+/[\w\-\.]+$', repo_url):
            raise ValueError("Invalid repository URL format")

        return True

    def handle_workflow_job(self, payload, delivery_id=None):
        """Process the workflow_job webhook payload from GitHub.

        Returns:
            dict: A result dict with 'action' and 'runner_name' keys.
        """
        # Validate payload structure
        self._validate_payload(payload)

        # https://docs.github.com/en/webhooks/webhook-events-and-payloads#workflow_job
        action = payload.get('action')
        workflow_job = payload.get('workflow_job', {})
        labels = workflow_job.get('labels', [])
        repo_name = payload.get('repository', {}).get('full_name')
        org_name = payload.get('organization', {}).get('login')
        job_id = workflow_job.get('id')

        # Sanitize log output - don't log full payload
        logger.info(
            "Processing workflow_job action: %s for %s, delivery_id: %s",
            action,
            org_name or repo_name,
            delivery_id,
        )

        # https://docs.github.com/en/webhooks/webhook-events-and-payloads?actionType=queued#workflow_job
        if action == 'queued':
            template_name = None
            if labels:
                for label in labels:
                    if label.startswith('gcp-') or label.lower() == 'dependabot':
                        template_name = label
                        break
            if template_name:
                logger.info(
                    "Found matching label prefix: %s, delivery_id: %s",
                    template_name,
                    delivery_id,
                )
                if self.tasks_client.enabled and isinstance(job_id, int):
                    task_payload = {
                        'job_id': job_id,
                        'template_name': template_name,
                        'repo_url': payload['repository'].get('html_url'),
                        'repo_owner_url': payload['repository'].get('owner', {}).get('html_url'),
                        'repo_name': repo_name,
                        'org_name': org_name,
                        'delivery_id': delivery_id,
                    }
                    try:
                        outcome = self.tasks_client.enqueue_provision(task_payload, job_id, delivery_id=delivery_id)
                        return {'action': outcome, 'runner_name': None}
                    except Exception as e:
                        # Better a runner created here than none: fall through to direct provisioning.
                        logger.error(
                            "Could not enqueue provisioning for job %s (%s); provisioning directly, delivery_id: %s",
                            job_id,
                            e,
                            delivery_id,
                        )
                if async_provisioning_enabled():
                    _provisioning_executor().submit(
                        self._provision_in_background,
                        template_name,
                        repo_name,
                        org_name,
                        delivery_id,
                    )
                    return {'action': 'accepted', 'runner_name': None}
                instance_name = self._handle_queued_job(
                    template_name,
                    repo_name,
                    org_name,
                    delivery_id=delivery_id,
                )
                return {'action': 'created', 'runner_name': instance_name}
            else:
                logger.warning(
                    "No matching gcp- label prefix found for labels %s. "
                    "Ignoring job. delivery_id: %s",
                    labels,
                    delivery_id,
                )
                return {'action': 'ignored', 'runner_name': None}

        # https://docs.github.com/en/webhooks/webhook-events-and-payloads?actionType=completed#workflow_job
        elif action == 'completed':
            runner_name = self._handle_completed_job(
                workflow_job, delivery_id=delivery_id
            )
            return {'action': 'deleted', 'runner_name': runner_name}

        return {'action': 'ignored', 'runner_name': None}

    def provision_from_task(self, payload):
        """
        Create the runner VM for one queued job, as asked by a Cloud Tasks task.

        Every attempt (the first and each retry) first checks that the job still needs a VM: a job
        that is no longer queued, or that already has a live VM, is skipped. So retries after a
        stockout, a quota error or a timed-out wait never leave a second runner behind.

        Returns:
            dict: {'action': 'created' | 'skipped', 'runner_name': str or None, 'reason': str}.

        Raises:
            ValueError: the payload is malformed (not worth retrying).
            ZoneCapacityError, QuotaExceededError, InstanceCreationError, Exception: retry later.
        """
        job_id = payload.get('job_id')
        template_name = payload.get('template_name')
        repo_url = payload.get('repo_url')
        repo_owner_url = payload.get('repo_owner_url')
        repo_name = payload.get('repo_name')
        org_name = payload.get('org_name')
        delivery_id = payload.get('delivery_id')
        if not isinstance(job_id, int) or not isinstance(template_name, str) or not template_name:
            raise ValueError("job_id and template_name are required")
        if not isinstance(repo_name, str) or not REPO_NAME_PATTERN.match(repo_name):
            raise ValueError("Invalid repository name")
        if repo_url and not REPO_URL_PATTERN.match(repo_url):
            raise ValueError("Invalid repository URL format")
        if repo_owner_url and not OWNER_URL_PATTERN.match(repo_owner_url):
            raise ValueError("Invalid repository owner URL format")

        existing = self.gcloud_client.find_live_instance_for_job(job_id)
        if existing:
            logger.info("Job %s already has VM %s; skipping, delivery_id: %s", job_id, existing, delivery_id)
            return {'action': 'skipped', 'runner_name': existing, 'reason': 'vm exists'}
        try:
            status = self.github_client.get_workflow_job_status(repo_name, job_id)
        except Exception as e:
            # Unknown is not "done": provisioning a runner nobody uses costs less than a stuck job.
            logger.warning("Could not read job %s status (%s); provisioning anyway, delivery_id: %s",
                           job_id, e, delivery_id)
            status = 'queued'
        if status != 'queued':
            logger.info("Job %s is %s, no longer queued; skipping, delivery_id: %s", job_id, status, delivery_id)
            return {'action': 'skipped', 'runner_name': None, 'reason': f'job {status}'}

        instance_name = self._handle_queued_job(
            template_name, repo_name, org_name, delivery_id=delivery_id, job_id=job_id
        )
        if instance_name is None:
            return {'action': 'skipped', 'runner_name': None, 'reason': 'no matching template'}
        return {'action': 'created', 'runner_name': instance_name, 'reason': ''}

    def _handle_queued_job(
        self,
        template_name,
        repo_name,
        org_name,
        delivery_id=None,
        job_id=None,
    ):
        """Handle queued workflow job.

        Returns:
            str or None: The name of the created runner instance.
        """
        if org_name:
            scope = {'org_name': org_name}
        elif repo_name:
            scope = {'repo_name': repo_name}
        else:
            logger.error(
                "Neither repository nor organization found in payload. "
                "Ignoring job. delivery_id: %s",
                delivery_id,
            )
            return None

        try:
            template = self.gcloud_client.find_template(template_name)
            if not template:
                logger.warning(
                    "No matching instance template found for label '%s'. "
                    "Skipping instance creation. delivery_id: %s",
                    template_name,
                    delivery_id,
                )
                return None
            logger.info(
                "Found matching instance template: %s, delivery_id: %s",
                template.name,
                delivery_id,
            )

            instance_name = self.gcloud_client.new_instance_name(template)
            jit_config, runner_id = self.github_client.generate_jit_config(
                instance_name, [template_name], delivery_id=delivery_id, **scope
            )
            try:
                return self.gcloud_client.create_runner_instance(
                    jit_config,
                    template,
                    instance_name,
                    repo_name,
                    delivery_id=delivery_id,
                    runner_label=template_name,
                    **({'job_id': job_id} if job_id is not None else {}),
                )
            except Exception:
                # Don't leave an orphaned offline runner registration behind.
                try:
                    self.github_client.delete_runner(runner_id, delivery_id=delivery_id, **scope)
                except Exception as cleanup_error:
                    logger.error(
                        "Failed to delete runner registration %s: %s, delivery_id: %s",
                        runner_id,
                        cleanup_error,
                        delivery_id,
                    )
                raise

        except Exception as e:
            logger.error(
                "Failed to spawn runner: %s, delivery_id: %s", str(e), delivery_id
            )
            raise

    def _provision_in_background(
        self, template_name, repo_name, org_name, delivery_id=None
    ):
        """Create the runner VM off the request thread; a failure is logged, never raised."""
        try:
            instance_name = self._handle_queued_job(
                template_name,
                repo_name,
                org_name,
                delivery_id=delivery_id,
            )
            logger.info(
                "Background provisioning finished, runner_name: %s, delivery_id: %s",
                instance_name,
                delivery_id,
            )
        except Exception as e:
            # _handle_queued_job already logged the cause; this marks the job as left queued.
            logger.error(
                "Background provisioning failed; the job stays queued: %s, delivery_id: %s",
                e,
                delivery_id,
            )

    def _handle_completed_job(self, workflow_job, delivery_id=None):
        """Handle completed workflow job.

        Returns:
            str or None: The name of the deleted runner instance.
        """
        runner_name = workflow_job.get('runner_name')
        logger.info(
            "Job completed. Cleaning up runner: %s, delivery_id: %s",
            runner_name,
            delivery_id,
        )

        if not runner_name:
            logger.warning(
                "Job completed but no runner_name found in payload. delivery_id: %s",
                delivery_id,
            )
            return None

        if not runner_name.startswith('gcp-runner-'):
            logger.warning("gcp-runner prefix not found in runner name %s. Ignoring job.", runner_name)
            return

        try:
            self.gcloud_client.delete_runner_instance(
                runner_name, delivery_id=delivery_id
            )
            return runner_name
        except Exception as e:
            logger.error(
                "Failed to delete runner %s: %s, delivery_id: %s",
                runner_name,
                str(e),
                delivery_id,
            )
            return runner_name
