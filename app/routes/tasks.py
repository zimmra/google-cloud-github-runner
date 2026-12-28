"""
Route Cloud Tasks calls, with a Google OIDC token, to provision the runner VM for one job.
"""
import logging
import os
from flask import Blueprint, request, jsonify
from app.clients.gcloud_client import InstanceCreationError, QuotaExceededError, ZoneCapacityError
from app.clients.github_client import JobStatusUnavailable
from app.services import WebhookService
from app.services.quota_backlog import AttemptInProgress
from app.utils.security import verify_google_oidc_token

logger = logging.getLogger(__name__)

tasks_bp = Blueprint('tasks', __name__, url_prefix='/tasks')


@tasks_bp.route('/provision', methods=['POST'])
def provision():
    """Create the VM for the job in the task body. A non-2xx answer makes Cloud Tasks retry."""
    claims, reason = verify_google_oidc_token(
        request.headers.get('Authorization'),
        os.environ.get('MANAGER_URL', '').strip().rstrip('/'),
        [os.environ.get('PROVISION_INVOKER_EMAIL', '')],
    )
    if claims is None:
        # The reason is logged, never returned: callers learn nothing about the configuration.
        logger.error("Provisioning task rejected: %s", reason)
        return jsonify({'status': 'forbidden'}), 403

    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        logger.error("Provisioning task rejected: body is not a JSON object")
        return jsonify({'status': 'error', 'message': 'invalid payload'}), 200  # not worth retrying

    job_id = payload.get('job_id')
    task_name = request.headers.get('X-CloudTasks-TaskName', '')
    attempt = request.headers.get('X-CloudTasks-TaskRetryCount', '0')
    if 'released_runner' in payload:
        logger.info("Capacity check task %s attempt %s", task_name, attempt)
    else:
        logger.info(
            "Provisioning task %s attempt %s for job %s, delivery_id: %s",
            task_name, attempt, job_id, payload.get('delivery_id'),
        )
    try:
        service = WebhookService()
        result = service.provision_from_task(payload)
    except AttemptInProgress:
        logger.info("Provisioning already in progress for job %s, retrying task", job_id)
        return jsonify({'status': 'retry', 'reason': 'attempt in progress'}), 503
    except JobStatusUnavailable as e:
        logger.warning("GitHub status unavailable for job %s (%s), retrying task", job_id, e)
        return jsonify({'status': 'retry', 'reason': 'job status unavailable'}), 503
    except ValueError as e:
        logger.error("Provisioning task for job %s rejected: %s", job_id, e)
        return jsonify({'status': 'skipped', 'job_id': job_id}), 200
    except QuotaExceededError:
        # Repeated 503s throttle the entire queue, including checks for newly freed capacity.
        # Only acknowledge after recording a durable successor or reaching the deadline.
        try:
            outcome = service.tasks_client.enqueue_quota_retry(payload)
        except Exception as exc:
            logger.warning("Quota retry handoff failed for job %s (%s), retaining task", job_id, type(exc).__name__)
            return jsonify({'status': 'retry', 'reason': 'quota handoff failed'}), 503
        if outcome == 'expired':
            logger.warning("Quota retry window exhausted for job %s", job_id)
            return jsonify({'status': 'skipped', 'reason': 'retry window exhausted'}), 200
        if outcome not in ('enqueued', 'duplicate'):
            return jsonify({'status': 'retry', 'reason': 'unconfirmed quota handoff'}), 503
        logger.info("Quota retry %s for job %s: %s", payload.get('quota_attempt', 0) + 1, job_id, outcome)
        return jsonify({'status': 'deferred', 'reason': 'quota'}), 200
    except ZoneCapacityError as e:
        logger.warning("Provisioning task for job %s: %s; Cloud Tasks will retry", job_id, e)
        return jsonify({'status': 'retry', 'reason': 'capacity or quota'}), 503
    except InstanceCreationError as e:
        logger.error("Provisioning task for job %s failed: %s; Cloud Tasks will retry", job_id, e)
        return jsonify({'status': 'retry', 'reason': 'creation failed'}), 500
    except Exception as e:
        logger.exception("Provisioning task for job %s failed: %s", job_id, e)
        return jsonify({'status': 'retry', 'reason': 'internal error'}), 500
    return jsonify({'status': 'success', **result}), 200
