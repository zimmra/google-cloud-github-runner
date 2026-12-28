"""Completion-driven provisioning keeps the original retry and the one-job VM lifecycle."""
from datetime import datetime, timezone
from unittest.mock import Mock, patch

import pytest

from app.clients.gcloud_client import QuotaExceededError, ZoneCapacityError
from app.clients.tasks_client import TasksClient
from app.services.quota_backlog import AttemptInProgress, QuotaBacklog
from app.services.webhook_service import WebhookService

RUNNER = 'gcp-runner-0123456789abcdef'
JOB = {'job_id': 456, 'repo_name': 'org/project', 'org_name': 'org', 'template_name': 'gcp-suite'}
DONE = {
    'action': 'completed', 'organization': {'login': 'org'}, 'repository': {'full_name': 'org/project'},
    'workflow_job': {'runner_name': RUNNER, 'labels': ['gcp-suite']},
}
WAKE = {'released_runner': RUNNER}


@pytest.fixture
def service():
    with patch('app.services.webhook_service.backlog', QuotaBacklog()), \
            patch('app.services.webhook_service.GCloudClient'), patch('app.services.webhook_service.GitHubClient'), \
            patch('app.services.webhook_service.TasksClient'):
        manager = WebhookService()
        manager.tasks_client.enabled = True
        manager.github_client.get_workflow_job_status.return_value = 'queued'
        manager.github_client.generate_jit_config.return_value = ('jit', 7)
        manager.gcloud_client.find_live_instance_for_job.return_value = None
        manager.gcloud_client.find_instance_zone.return_value = None
        manager.gcloud_client.create_runner_instance.side_effect = [QuotaExceededError(), 'gcp-runner-new']
        yield manager


def block(service):
    with pytest.raises(QuotaExceededError):
        service.provision_from_task(JOB)


def test_quota_then_release_creates_one_fresh_runner_and_original_retry_finds_it(service):
    block(service)
    service.handle_workflow_job(DONE)
    service.gcloud_client.delete_runner_instance.assert_called_once_with(RUNNER, delivery_id=None)
    service.tasks_client.enqueue_release.assert_called_once_with(RUNNER)
    assert service.provision_from_task(WAKE)['runner_name'] == 'gcp-runner-new'
    service.tasks_client.enqueue_check.assert_called_once_with(JOB)
    assert service.provision_from_task(WAKE)['action'] == 'skipped'
    service.gcloud_client.find_live_instance_for_job.return_value = 'gcp-runner-new'
    assert service.provision_from_task(JOB)['reason'] == 'vm exists'
    assert service.gcloud_client.create_runner_instance.call_count == 2


def test_no_waiters_or_zone_stockout_does_not_trigger_early_retry(service):
    service.handle_workflow_job(DONE)
    service.gcloud_client.create_runner_instance.side_effect = ZoneCapacityError('stockout')
    with pytest.raises(ZoneCapacityError):
        service.provision_from_task(JOB)
    service.handle_workflow_job(DONE)
    service.tasks_client.enqueue_release.assert_not_called()


@pytest.mark.parametrize('deleted', [None, RuntimeError('delete failed')])
def test_missing_or_failed_deletion_does_not_trigger_retry(service, deleted):
    block(service)
    service.gcloud_client.delete_runner_instance.side_effect = [deleted]
    service.handle_workflow_job(DONE)
    service.tasks_client.enqueue_release.assert_not_called()


def test_still_deleting_or_lost_worker_state_leaves_regular_retry_intact(service):
    block(service)
    service.handle_workflow_job(DONE)
    service.gcloud_client.find_instance_zone.return_value = 'us-central1-a'
    assert service.provision_from_task(WAKE)['action'] == 'skipped'
    service.gcloud_client.find_instance_zone.return_value = None
    with patch('app.services.webhook_service.backlog', QuotaBacklog()):
        assert service.provision_from_task(WAKE)['action'] == 'skipped'
        assert service.provision_from_task(JOB)['action'] == 'created'


def test_cancelled_job_stops_early_attempt(service):
    block(service)
    service.handle_workflow_job(DONE)
    service.github_client.get_workflow_job_status.return_value = 'completed'
    assert service.provision_from_task(WAKE)['action'] == 'skipped'
    assert service.gcloud_client.create_runner_instance.call_count == 1


def test_ordinary_attempt_wins_before_release_task_runs(service):
    block(service)
    service.handle_workflow_job(DONE)
    assert service.provision_from_task(JOB)['action'] == 'created'
    assert service.provision_from_task(WAKE)['action'] == 'skipped'


def test_wake_failure_does_not_fork_a_retry_chain(service):
    block(service)
    service.handle_workflow_job(DONE)
    service.gcloud_client.create_runner_instance.side_effect = [QuotaExceededError(), 'gcp-runner-new']
    assert service.provision_from_task(WAKE)['action'] == 'skipped'
    assert service.provision_from_task(WAKE)['action'] == 'skipped'
    assert service.provision_from_task(JOB)['action'] == 'created'


def test_release_enqueue_failure_preserves_cleanup_and_original_retry(service):
    block(service)
    service.tasks_client.enqueue_release.side_effect = RuntimeError('queue unavailable')
    assert service.handle_workflow_job(DONE)['runner_name'] == RUNNER
    assert service.provision_from_task(JOB)['action'] == 'created'


def test_concurrent_attempts_are_serialized_and_one_release_can_only_wake_one_job():
    queue = QuotaBacklog()
    for job in (JOB, dict(JOB, job_id=457)):
        with pytest.raises(QuotaExceededError):
            queue.attempt(job, Mock(side_effect=QuotaExceededError()))
    assert queue.release(RUNNER, ['gcp-suite'], 'org', 'org/another-repo')
    assert not queue.release(RUNNER, ['gcp-suite'], 'org', 'org/another-repo')

    def retry(payload):
        assert payload == JOB
        with pytest.raises(AttemptInProgress):
            queue.attempt(JOB, Mock())
        return 'created'

    assert queue.wake(RUNNER, retry) == 'created'
    assert queue.wake(RUNNER, retry) is None


def test_only_matching_scope_and_template_can_wake_an_unexpired_hint():
    queue = QuotaBacklog()
    with patch('app.services.quota_backlog.time.monotonic', return_value=0):
        with pytest.raises(QuotaExceededError):
            queue.attempt(dict(JOB, org_name=None), Mock(side_effect=QuotaExceededError()))
        assert not queue.release(RUNNER, ['gcp-suite'], 'org', 'org/project')
        assert not queue.release(RUNNER, ['gcp-suite'], None, 'org/other')
        assert not queue.release(RUNNER, ['gcp-other'], None, 'org/project')
        assert queue.release(RUNNER, ['gcp-suite'], None, 'org/project')
    with patch('app.services.quota_backlog.time.monotonic', return_value=181):
        assert queue.wake(RUNNER, Mock()) is None
        assert not queue.release(RUNNER, ['gcp-suite'], None, 'org/project')


def test_release_task_is_delayed_named_and_authenticated():
    client = TasksClient()
    client.queue = 'projects/p/locations/r/queues/q'
    client.invoker_email = 'invoker@example.test'
    client.manager_url = 'https://manager.example.test'
    client._client = Mock()
    with patch('app.clients.tasks_client.datetime') as clock:
        clock.now.return_value = datetime(2026, 12, 24, tzinfo=timezone.utc)
        client.enqueue_release(RUNNER)
    task = client._client.create_task.call_args.kwargs['request'].task
    assert task.name == f'{client.queue}/tasks/released-{RUNNER}'
    assert task.schedule_time == datetime(2026, 12, 24, 0, 0, 25, tzinfo=timezone.utc)
    assert task.http_request.url == client.manager_url + '/tasks/provision'
    assert task.http_request.oidc_token.service_account_email == client.invoker_email
    assert task.http_request.oidc_token.audience == client.manager_url


@patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': 'invoker'}, ''))
def test_queue_route_schedules_successor_and_rechecks_on_release(verify, service, client):
    service.tasks_client.enqueue_quota_retry.return_value = 'enqueued'
    with patch('app.routes.tasks.WebhookService', return_value=service):
        response = client.post('/tasks/provision', json=JOB)
        assert response.status_code == 200 and response.json['status'] == 'deferred'
        service.tasks_client.enqueue_quota_retry.assert_called_once_with(JOB)
        service.handle_workflow_job(DONE)
        result = client.post('/tasks/provision', json=WAKE)
        assert result.status_code == 200 and result.json['action'] == 'created'
        service.gcloud_client.find_instance_zone.assert_called_once_with(RUNNER)
        service.gcloud_client.find_live_instance_for_job.assert_called_with(JOB['job_id'])
        assert service.github_client.get_workflow_job_status.call_count == 2


@patch('app.routes.tasks.verify_google_oidc_token', return_value=(None, 'missing token'))
def test_unauthenticated_release_cannot_consume_capacity(verify, client):
    with patch('app.routes.tasks.WebhookService') as manager:
        assert client.post('/tasks/provision', json=WAKE).status_code == 403
        manager.assert_not_called()


def test_replacement_attempt_preserves_its_check_number(service):
    service.gcloud_client.live_pool.return_value = []
    check = dict(JOB, check=3)
    with pytest.raises(QuotaExceededError):
        service.provision_from_task(check)
    service.handle_workflow_job(DONE)
    assert service.provision_from_task(WAKE)['action'] == 'created'
    service.tasks_client.enqueue_check.assert_called_once_with(check)
    assert service.gcloud_client.create_runner_instance.call_args.kwargs['check'] == 3


def test_deadline_blocks_both_early_and_scheduled_retries(service):
    payload = dict(JOB, quota_attempt=2, retry_until=101)
    with patch('app.services.webhook_service.time.time', return_value=100), pytest.raises(QuotaExceededError):
        service.provision_from_task(payload)
    service.handle_workflow_job(DONE)
    with patch('app.services.webhook_service.time.time', return_value=101):
        assert service.provision_from_task(WAKE)['reason'] == 'retry window exhausted'
        assert service.provision_from_task(payload)['reason'] == 'retry window exhausted'
    assert service.gcloud_client.create_runner_instance.call_count == 1
    service.tasks_client.enqueue_quota_retry.assert_not_called()


def test_early_failure_does_not_schedule_a_second_successor(service):
    block(service)
    service.handle_workflow_job(DONE)
    service.gcloud_client.create_runner_instance.side_effect = QuotaExceededError()
    assert service.provision_from_task(WAKE)['action'] == 'skipped'
    service.tasks_client.enqueue_quota_retry.assert_not_called()


def test_assignment_logging_does_not_touch_vm(service, caplog):
    with caplog.at_level('INFO'):
        event = {**DONE, 'action': 'in_progress', 'workflow_job': {'id': 123, 'runner_name': RUNNER}}
        service.handle_workflow_job(event)
    assert f'Runner {RUNNER} assigned to job 123' in caplog.text
    service.gcloud_client.delete_runner_instance.assert_not_called()
    service.gcloud_client.create_runner_instance.assert_not_called()


@pytest.mark.parametrize('online,reason', [(True, 'idle runner'), (False, None)])
def test_delayed_registration_diagnostics_respect_existing_pool_decisions(service, caplog, online, reason):
    service.github_client.pool_runners.return_value = {RUNNER: {'busy': False, 'status': 'online'}} if online else {}
    service.gcloud_client.live_pool.return_value = [(RUNNER, '456', '0', 190)]
    assert service._wait_reason(456, 'gcp-suite', 'org/project', 'org', 1) == reason
    assert RUNNER in caplog.text
    assert '190s' in caplog.text
    service.gcloud_client.delete_runner_instance.assert_not_called()
