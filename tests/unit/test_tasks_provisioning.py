"""
Tests for the Cloud Tasks handoff: enqueueing from the webhook, the task route and its OIDC check,
and the per-attempt checks that keep retries from leaving a second runner behind.
"""
import json
from unittest.mock import MagicMock, Mock, patch

import pytest
from google.api_core import exceptions as gapi_exceptions

from app.clients.gcloud_client import InstanceCreationError, QuotaExceededError, ZoneCapacityError
from app.clients.tasks_client import TasksClient
from app.services.webhook_service import WebhookService
from app.utils.security import verify_google_oidc_token

QUEUE = 'projects/test-project/locations/us-central1/queues/github-runners-provision'
MANAGER_URL = 'https://manager-123.us-central1.run.app'
INVOKER = 'github-runners-provisioner@test-project.iam.gserviceaccount.com'

QUEUED_PAYLOAD = {
    'action': 'queued',
    'workflow_job': {'id': 4242, 'labels': ['gcp-ubuntu-24-04-8core']},
    'repository': {
        'html_url': 'https://github.com/acme/app',
        'full_name': 'acme/app',
        'owner': {'html_url': 'https://github.com/acme'},
    },
    'organization': {'login': 'acme'},
}

TASK_BODY = {
    'job_id': 4242,
    'template_name': 'gcp-ubuntu-24-04-8core',
    'repo_url': 'https://github.com/acme/app',
    'repo_owner_url': 'https://github.com/acme',
    'repo_name': 'acme/app',
    'org_name': 'acme',
    'delivery_id': 'd-1',
}


@pytest.fixture
def queue_env(monkeypatch):
    monkeypatch.setenv('PROVISION_QUEUE', QUEUE)
    monkeypatch.setenv('MANAGER_URL', MANAGER_URL)
    monkeypatch.setenv('PROVISION_INVOKER_EMAIL', INVOKER)


class TestTasksClient:
    def test_disabled_without_full_configuration(self, monkeypatch):
        monkeypatch.setenv('PROVISION_QUEUE', QUEUE)
        monkeypatch.delenv('MANAGER_URL', raising=False)
        assert TasksClient().enabled is False

    def test_task_is_named_by_job_and_carries_an_oidc_token(self, queue_env):
        client = TasksClient()
        client._client = MagicMock()
        client._client.create_task.return_value.name = f'{QUEUE}/tasks/job-4242'

        with patch('app.clients.tasks_client.time.time', return_value=100):
            assert client.enqueue_provision(TASK_BODY, 4242, delivery_id='d-1') == 'enqueued'

        request = client._client.create_task.call_args.kwargs['request']
        assert request.parent == QUEUE
        assert request.task.name == f'{QUEUE}/tasks/job-4242'
        assert request.task.http_request.url == f'{MANAGER_URL}/tasks/provision'
        assert request.task.http_request.oidc_token.service_account_email == INVOKER
        assert request.task.http_request.oidc_token.audience == MANAGER_URL
        assert json.loads(request.task.http_request.body) == dict(TASK_BODY, retry_until=3700)
        assert request.task.dispatch_deadline.seconds == 1800

    def test_redelivery_is_a_duplicate_not_a_second_task(self, queue_env):
        client = TasksClient()
        client._client = MagicMock()
        client._client.create_task.side_effect = gapi_exceptions.AlreadyExists('task exists')
        assert client.enqueue_provision(TASK_BODY, 4242) == 'duplicate'


@patch('app.services.webhook_service.GCloudClient')
@patch('app.services.webhook_service.GitHubClient')
class TestWebhookHandoff:
    def test_queued_job_is_enqueued_without_provisioning(self, gh, gc, queue_env):
        with patch.object(TasksClient, 'enqueue_provision', return_value='enqueued') as enqueue:
            result = WebhookService().handle_workflow_job(QUEUED_PAYLOAD, delivery_id='d-1')
        assert result == {'action': 'enqueued', 'runner_name': None}
        enqueue.assert_called_once_with(TASK_BODY, 4242, delivery_id='d-1')
        gc.return_value.create_runner_instance.assert_not_called()

    def test_enqueue_failure_falls_back_to_direct_provisioning(self, gh, gc, queue_env, monkeypatch):
        monkeypatch.delenv('ASYNC_PROVISIONING', raising=False)
        gh.return_value.generate_jit_config.return_value = ('jit', 31)
        gc.return_value.create_runner_instance.return_value = 'gcp-runner-x'
        with patch.object(TasksClient, 'enqueue_provision', side_effect=RuntimeError('queue down')):
            result = WebhookService().handle_workflow_job(QUEUED_PAYLOAD, delivery_id='d-1')
        assert result == {'action': 'created', 'runner_name': 'gcp-runner-x'}


@patch('app.services.webhook_service.GCloudClient')
@patch('app.services.webhook_service.GitHubClient')
class TestProvisionFromTask:
    def test_creates_the_vm_labelled_with_the_job(self, gh, gc):
        gc.return_value.find_live_instance_for_job.return_value = None
        gh.return_value.get_workflow_job_status.return_value = 'queued'
        gh.return_value.generate_jit_config.return_value = ('jit', 31)
        gc.return_value.create_runner_instance.return_value = 'gcp-runner-x'

        result = WebhookService().provision_from_task(dict(TASK_BODY))

        assert result['action'] == 'created'
        gh.return_value.generate_jit_config.assert_called_once_with(
            gc.return_value.new_instance_name.return_value, [TASK_BODY['template_name']], org_name='acme', delivery_id='d-1'
        )
        assert gc.return_value.create_runner_instance.call_args.kwargs['job_id'] == 4242

    def test_skips_a_job_that_already_has_a_vm(self, gh, gc):
        gh.return_value.get_workflow_job_status.return_value = 'queued'
        gc.return_value.find_live_instance_for_job.return_value = 'gcp-runner-old'
        result = WebhookService().provision_from_task(dict(TASK_BODY))
        assert result == {'action': 'waiting', 'runner_name': 'gcp-runner-old', 'reason': 'vm exists'}
        gc.return_value.create_runner_instance.assert_not_called()

    @pytest.mark.parametrize('status', ['in_progress', 'completed'])
    def test_skips_a_job_that_is_no_longer_queued(self, gh, gc, status):
        gc.return_value.find_live_instance_for_job.return_value = None
        gh.return_value.get_workflow_job_status.return_value = status
        result = WebhookService().provision_from_task(dict(TASK_BODY))
        assert result['action'] == 'skipped'
        gc.return_value.create_runner_instance.assert_not_called()

    def test_unreadable_job_status_retries_without_provisioning(self, gh, gc):
        gc.return_value.find_live_instance_for_job.return_value = None
        gh.return_value.get_workflow_job_status.side_effect = RuntimeError('GitHub down')
        with pytest.raises(RuntimeError, match='GitHub down'):
            WebhookService().provision_from_task(dict(TASK_BODY))
        gc.return_value.create_runner_instance.assert_not_called()

    @pytest.mark.parametrize('change', [
        {'job_id': '4242'},
        {'template_name': ''},
        {'check': -1},
        {'check': True},
        {'check': 21},
        {'org_name': 'unrelated'},
        {'repo_name': 'acme/app; rm -rf /'},
        {'repo_url': 'https://evil.example/acme/app'},
        {'repo_owner_url': 'https://github.com/acme/../x y'},
    ])
    def test_malformed_payload_is_refused(self, gh, gc, change):
        with pytest.raises(ValueError):
            WebhookService().provision_from_task({**TASK_BODY, **change})
        gc.return_value.find_live_instance_for_job.assert_not_called()


class TestOidcVerification:
    def test_unconfigured_route_refuses(self):
        claims, reason = verify_google_oidc_token('Bearer x', '', [INVOKER])
        assert claims is None and 'not configured' in reason

    def test_missing_bearer_refuses(self):
        claims, reason = verify_google_oidc_token(None, MANAGER_URL, [INVOKER])
        assert claims is None and reason == 'missing bearer token'

    @patch('google.oauth2.id_token.verify_oauth2_token')
    def test_only_the_provisioner_identity_is_allowed(self, verify):
        verify.return_value = {'email': 'someone@example.com', 'email_verified': True}
        claims, reason = verify_google_oidc_token('Bearer tok', MANAGER_URL, [INVOKER])
        assert claims is None and 'not allowed' in reason
        assert verify.call_args.kwargs['audience'] == MANAGER_URL

        verify.return_value = {'email': INVOKER.upper(), 'email_verified': True}
        claims, reason = verify_google_oidc_token('Bearer tok', MANAGER_URL, [INVOKER])
        assert claims is not None and reason == ''

    @patch('google.oauth2.id_token.verify_oauth2_token', side_effect=ValueError('Token expired'))
    def test_invalid_token_refuses(self, verify):
        claims, reason = verify_google_oidc_token('Bearer tok', MANAGER_URL, [INVOKER])
        assert claims is None and 'Token expired' in reason


class TestProvisionRoute:
    def _post(self, client, body=None):
        return client.post(
            '/tasks/provision',
            data=json.dumps(TASK_BODY if body is None else body),
            content_type='application/json',
            headers={'Authorization': 'Bearer tok', 'X-CloudTasks-TaskRetryCount': '2'},
        )

    @patch('app.routes.tasks.verify_google_oidc_token', return_value=(None, 'caller x is not allowed'))
    def test_rejected_caller_learns_nothing(self, verify, client):
        response = self._post(client)
        assert response.status_code == 403
        assert response.json == {'status': 'forbidden'}

    @pytest.mark.parametrize('error,status', [
        (ZoneCapacityError('no zone'), 503),
        (QuotaExceededError('C3D_CPUS'), 503),
        (InstanceCreationError('timed out'), 500),
        (RuntimeError('boom'), 500),
        (ValueError('bad'), 200),
    ])
    @patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': INVOKER}, ''))
    @patch('app.routes.tasks.WebhookService')
    def test_errors_map_to_retry_or_done(self, service, verify, client, error, status):
        service.return_value.provision_from_task.side_effect = error
        assert self._post(client).status_code == status

    @patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': INVOKER}, ''))
    @patch('app.routes.tasks.WebhookService')
    def test_success(self, service, verify, client):
        service.return_value.provision_from_task.return_value = {
            'action': 'created', 'runner_name': 'gcp-runner-x', 'reason': ''
        }
        response = self._post(client)
        assert response.status_code == 200
        assert response.json['runner_name'] == 'gcp-runner-x'

    @patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': INVOKER}, ''))
    def test_non_object_body_is_not_retried(self, verify, client):
        assert self._post(client, body=[1, 2]).status_code == 200

    @pytest.mark.parametrize('next_status', ['queued', 'completed'])
    @patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': INVOKER}, ''))
    @patch('app.services.webhook_service.GCloudClient')
    @patch('app.services.webhook_service.GitHubClient')
    def test_unknown_job_retries_then_obeys_confirmed_status(self, gh, gc, verify, client, queue_env, next_status):
        gh.return_value.get_workflow_job_status.side_effect = [None, next_status]
        gh.return_value.generate_jit_config.return_value = ('jit', 31)
        gc.return_value.find_live_instance_for_job.return_value = None
        gc.return_value.create_runner_instance.return_value = 'gcp-runner-test'
        with patch.object(TasksClient, 'enqueue_check') as enqueue:
            first = self._post(client)
            assert first.status_code == 503 and first.json['status'] == 'retry'
            gh.return_value.generate_jit_config.assert_not_called()
            gc.return_value.create_runner_instance.assert_not_called()
            enqueue.assert_not_called()

            second = self._post(client)
            assert second.status_code == 200
            if next_status == 'queued':
                assert second.json['action'] == 'created'
                gc.return_value.create_runner_instance.assert_called_once()
                enqueue.assert_called_once_with(TASK_BODY)
            else:
                assert second.json['action'] == 'skipped'
                gh.return_value.generate_jit_config.assert_not_called()
                gc.return_value.create_runner_instance.assert_not_called()
                enqueue.assert_not_called()

    @patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': INVOKER}, ''))
    @patch('app.services.webhook_service.GCloudClient')
    @patch('app.services.webhook_service.GitHubClient')
    def test_unknown_status_after_pool_scan_retries_same_check(self, gh, gc, verify, client, queue_env):
        gh.return_value.get_workflow_job_status.side_effect = ['queued', None, 'queued', 'queued']
        gh.return_value.generate_jit_config.return_value = ('jit', 31)
        gc.return_value.live_pool.return_value = []
        gc.return_value.create_runner_instance.return_value = 'gcp-runner-test'
        check = dict(TASK_BODY, check=1)
        with patch.object(TasksClient, 'enqueue_check') as enqueue:
            assert self._post(client, check).status_code == 503
            gh.return_value.generate_jit_config.assert_not_called()
            gc.return_value.create_runner_instance.assert_not_called()
            enqueue.assert_not_called()
            assert self._post(client, check).json['action'] == 'created'
            gc.return_value.create_runner_instance.assert_called_once()
            assert gc.return_value.create_runner_instance.call_args.kwargs['check'] == 1
            enqueue.assert_called_once_with(check)

    @pytest.mark.parametrize('code,body,reason', [
        (404, {}, 'HTTP 404'),
        (200, {}, 'missing or invalid status'),
        (200, {'status': None}, 'missing or invalid status'),
        (200, {'status': 'unexpected'}, 'missing or invalid status'),
        (200, [], 'missing or invalid status'),
        (200, ValueError('private response'), 'malformed JSON'),
    ])
    @patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': INVOKER}, ''))
    @patch('app.services.webhook_service.GCloudClient')
    @patch('app.clients.github_client.GitHubClient.get_installation_access_token', return_value='inst')
    @patch('app.clients.github_client.requests.get')
    def test_status_lookup_failures_are_retryable(self, get, token, gc, verify, client, caplog, code, body, reason):
        get.return_value.status_code = code
        if isinstance(body, Exception):
            get.return_value.json.side_effect = body
        else:
            get.return_value.json.return_value = body
        response = self._post(client)
        assert response.status_code == 503 and response.json['status'] == 'retry'
        assert reason in caplog.text and 'private response' not in caplog.text
        gc.return_value.create_runner_instance.assert_not_called()


class TestJobLookups:
    @patch('app.clients.gcloud_client.compute_v1')
    def test_find_live_instance_for_job_ignores_stopped_vms(self, compute, monkeypatch):
        from app.clients.gcloud_client import GCloudClient
        stopped, live = Mock(status='TERMINATED'), Mock(status='RUNNING')
        stopped.name, live.name = 'gcp-runner-a', 'gcp-runner-b'
        compute.InstancesClient.return_value.aggregated_list.return_value = [
            ('zones/us-central1-a', Mock(instances=[stopped])),
            ('zones/us-central1-b', Mock(instances=[live])),
        ]
        assert GCloudClient().find_live_instance_for_job(4242) == 'gcp-runner-b'
        request = compute.AggregatedListInstancesRequest.call_args.kwargs
        assert request['filter'] == 'labels.gha-job-id = "4242"'

    @patch('app.clients.github_client.requests.get')
    def test_job_status_and_unknown_job(self, get):
        from app.clients.github_client import GitHubClient
        client = GitHubClient()
        client.get_installation_access_token = Mock(return_value='inst')
        get.return_value = Mock(status_code=200, json=Mock(return_value={'status': 'queued'}))
        assert client.get_workflow_job_status('acme/app', 4242) == 'queued'
        assert get.call_args.args[0] == 'https://api.github.com/repos/acme/app/actions/jobs/4242'
        get.return_value = Mock(status_code=404)
        assert client.get_workflow_job_status('acme/app', 4242) is None


class TestDelayedChecks:
    @patch('app.clients.tasks_client.datetime')
    def test_delayed_task_uses_same_queue_and_identity_with_independent_name(self, clock, queue_env):
        from datetime import datetime, timezone
        clock.now.return_value = datetime(2026, 12, 17, 21, 41, tzinfo=timezone.utc)
        client = TasksClient()
        client._client = MagicMock()
        client.enqueue_check(dict(TASK_BODY, quota_attempt=2, retry_until=3700))
        task = client._client.create_task.call_args.kwargs['request'].task
        assert task.name == f'{QUEUE}/tasks/job-4242-check-1'
        assert task.schedule_time == datetime(2026, 12, 17, 21, 44, tzinfo=timezone.utc)
        assert task.http_request.oidc_token.service_account_email == INVOKER
        assert json.loads(task.http_request.body) == dict(TASK_BODY, check=1, retry_until=3700)

    @pytest.mark.parametrize('template,delay', [('gcp-shared-browser', 30), ('gcp-ubuntu-24-04-8core', None)])
    @patch('app.clients.tasks_client.datetime')
    def test_only_a_shared_pool_waits_before_its_first_runner(self, clock, template, delay, queue_env):
        from datetime import datetime, timezone
        clock.now.return_value = datetime(2026, 12, 17, 21, 41, tzinfo=timezone.utc)
        client = TasksClient()
        client._client = MagicMock()
        client.enqueue_provision(dict(TASK_BODY, template_name=template), 4242)
        task = client._client.create_task.call_args.kwargs['request'].task
        if delay is None:
            assert task.schedule_time is None
        else:
            assert task.schedule_time == datetime(2026, 12, 17, 21, 41, delay, tzinfo=timezone.utc)

    @pytest.fixture
    def service(self, queue_env):
        with patch('app.services.webhook_service.GCloudClient'), patch('app.services.webhook_service.GitHubClient'):
            service = WebhookService()
            service.tasks_client.enqueue_check = Mock()
            service.github_client.generate_jit_config.return_value = ('jit', 31)
            service.github_client.get_workflow_job_status.return_value = 'queued'
            service.gcloud_client.find_live_instance_for_job.return_value = None
            return service

    def test_quota_retry_stops_after_cross_assignment_but_displaced_job_recovers(self, service):
        gh, gc = service.github_client, service.gcloud_client
        other = dict(TASK_BODY, job_id=5252)
        gc.create_runner_instance.side_effect = ['runner-a', QuotaExceededError('quota'), 'runner-b']
        service.provision_from_task(TASK_BODY)
        service.tasks_client.enqueue_check.assert_called_once_with(TASK_BODY)
        with pytest.raises(QuotaExceededError):
            service.provision_from_task(other)
        gh.delete_runner.assert_called_once_with(31, delivery_id='d-1', org_name='acme')

        # GitHub assigned runner-a to the second job. The second task correctly stops.
        gh.get_workflow_job_status.return_value = 'in_progress'
        assert service.provision_from_task(other)['action'] == 'skipped'
        gh.get_workflow_job_status.return_value = 'queued'
        gh.pool_runners.return_value = {'runner-a': {'busy': True, 'status': 'online'}}
        gc.live_pool.return_value = [('runner-a', '4242', None, 220)]
        check = dict(TASK_BODY, check=1)
        assert service.provision_from_task(check)['runner_name'] == 'runner-b'
        assert gc.create_runner_instance.call_args.kwargs['check'] == 1
        service.tasks_client.enqueue_check.assert_called_with(check)

        # A retry after a lost response cannot launch a second replacement.
        gc.live_pool.return_value.append(('runner-b', '4242', '1', 220))
        assert service.provision_from_task(check)['reason'] == 'already replaced'
        assert gc.create_runner_instance.call_count == 3
        gh.get_workflow_job_status.return_value = 'in_progress'
        service.tasks_client.enqueue_check.reset_mock()
        assert service.provision_from_task(dict(check, check=2))['action'] == 'skipped'
        service.tasks_client.enqueue_check.assert_not_called()

    @pytest.mark.parametrize('age,busy,status,reason', [
        (240, False, 'online', 'idle runner'),
        (60, False, 'offline', 'runner starting'),
    ])
    def test_waits_for_idle_or_booting_capacity(self, service, age, busy, status, reason):
        service.github_client.pool_runners.return_value = {'vm': {'busy': busy, 'status': status}}
        service.gcloud_client.live_pool.return_value = [('vm', '123', None, age)]
        check = dict(TASK_BODY, check=1)
        assert service.provision_from_task(check)['reason'] == reason
        service.gcloud_client.create_runner_instance.assert_not_called()
        service.tasks_client.enqueue_check.assert_called_once_with(check)

    def test_offline_replacements_are_bounded_and_checks_end(self, service):
        service.github_client.pool_runners.return_value = {}
        service.gcloud_client.live_pool.return_value = [('a', '4242', None, 620), ('b', '4242', '1', 400)]
        assert service.provision_from_task(dict(TASK_BODY, check=20))['reason'] == 'offline runner limit'
        service.tasks_client.enqueue_check.assert_not_called()
        service.gcloud_client.create_runner_instance.assert_not_called()

    def test_assignment_during_scan_cancels_replacement(self, service):
        service.github_client.get_workflow_job_status.side_effect = ['queued', 'completed']
        service.gcloud_client.live_pool.return_value = []
        assert service.provision_from_task(dict(TASK_BODY, check=1))['action'] == 'skipped'
        service.gcloud_client.create_runner_instance.assert_not_called()
        service.tasks_client.enqueue_check.assert_not_called()

    def test_insert_timeout_keeps_jit_registration(self, service):
        from app.clients.gcloud_client import InsertPending
        service.gcloud_client.create_runner_instance.side_effect = InsertPending('timeout')
        with pytest.raises(InsertPending):
            service.provision_from_task(TASK_BODY)
        service.github_client.delete_runner.assert_not_called()

    @patch('app.clients.github_client.requests.get')
    def test_runner_lookup_uses_org_and_all_pages(self, get):
        from app.clients.github_client import GitHubClient
        client = GitHubClient()
        client.get_installation_access_token = Mock(return_value='inst')
        runner = {'name': 'vm', 'busy': True, 'labels': [{'name': 'gcp-suite'}]}
        get.side_effect = [Mock(json=Mock(return_value={'runners': [{'labels': []}] * 100})),
                           Mock(json=Mock(return_value={'runners': [runner]}))]
        assert client.pool_runners('gcp-suite', 'acme', 'acme/app') == {'vm': runner}
        assert get.call_args.args[0] == 'https://api.github.com/orgs/acme/actions/runners'
        assert get.call_args.kwargs['params']['page'] == 2

    @patch('app.clients.gcloud_client.datetime')
    @patch('app.clients.gcloud_client.compute_v1')
    def test_live_pool_scope_and_age(self, compute, clock):
        from datetime import datetime, timezone
        from app.clients.gcloud_client import GCloudClient
        clock.now.return_value = datetime(2026, 12, 17, 21, 44, tzinfo=timezone.utc)
        clock.fromisoformat.side_effect = datetime.fromisoformat

        def vm(owner, repo, template, status='RUNNING'):
            labels = {'gha-owner': owner, 'gha-repo': repo, 'gha-runner': template, 'gha-job-id': '4242'}
            instance = Mock(labels=labels, status=status, creation_timestamp='2026-12-17T13:41:00-08:00')
            instance.name = 'gcp-runner-' + repo
            return instance

        vms = [vm('acme', 'app', 'suite'), vm('acme', 'other', 'suite'), vm('other', 'app', 'suite'),
               vm('acme', 'app', 'wrong'), vm('acme', 'old', 'suite', 'STOPPING')]
        compute.InstancesClient.return_value.aggregated_list.return_value = [('zone', Mock(instances=vms))]
        client = GCloudClient()
        assert list(client.live_pool('suite', None, 'acme/app')) == [('gcp-runner-app', '4242', None, 180)]
        assert len(list(client.live_pool('suite', 'acme', 'acme/app'))) == 2


class TestQuotaSuccessors:
    @pytest.fixture(autouse=True)
    def clients(self):
        with patch('app.services.webhook_service.GCloudClient'), patch('app.services.webhook_service.GitHubClient'):
            yield

    @pytest.mark.parametrize('previous,delay', [(0, 15), (1, 30), (2, 60), (3, 120), (8, 120)])
    def test_retry_chain_preserves_check_deadline_and_identity(self, previous, delay, queue_env):
        from datetime import datetime, timezone
        client = TasksClient()
        client._client = MagicMock()
        body = dict(TASK_BODY, check=2, quota_attempt=previous, retry_until=3700)
        with patch('app.clients.tasks_client.time.time', return_value=100), \
                patch('app.clients.tasks_client.datetime') as clock:
            clock.now.return_value = datetime.fromtimestamp(100, timezone.utc)
            assert client.enqueue_quota_retry(body) == 'enqueued'
        task = client._client.create_task.call_args.kwargs['request'].task
        assert task.name == f'{QUEUE}/tasks/job-4242-check-2-quota-{previous + 1}'
        assert task.schedule_time.timestamp() == 100 + delay
        assert task.http_request.oidc_token.service_account_email == INVOKER
        assert task.http_request.oidc_token.audience == MANAGER_URL
        assert json.loads(task.http_request.body) == dict(body, quota_attempt=previous + 1)

    def test_legacy_delivery_gets_a_bounded_deadline(self, queue_env, monkeypatch):
        monkeypatch.setenv('PROVISION_RETRY_SECONDS', '900')
        client = TasksClient()
        client._client = MagicMock()
        with patch('app.clients.tasks_client.time.time', return_value=100):
            assert client.enqueue_quota_retry(TASK_BODY) == 'enqueued'
        task = client._client.create_task.call_args.kwargs['request'].task
        assert task.name == f'{QUEUE}/tasks/job-4242-quota-1'
        assert json.loads(task.http_request.body) == dict(TASK_BODY, quota_attempt=1, retry_until=1000)

    @pytest.mark.parametrize('error,code', [(gapi_exceptions.AlreadyExists('duplicate'), 200),
                                            (gapi_exceptions.DeadlineExceeded('timeout'), 503)])
    @patch('app.routes.tasks.verify_google_oidc_token', return_value=({'email': INVOKER}, ''))
    def test_ambiguous_handoff_requires_retry_but_confirmed_duplicate_is_safe(self, verify, error, code, client, queue_env):
        service = WebhookService()
        service.tasks_client._client = MagicMock()
        service.tasks_client._client.create_task.side_effect = error
        with patch('app.routes.tasks.WebhookService', return_value=service), \
                patch.object(service, '_ensure_runner', side_effect=QuotaExceededError()):
            response = client.post('/tasks/provision', json=TASK_BODY)
        assert response.status_code == code

    @pytest.mark.parametrize('payload', [{'quota_attempt': -1}, {'quota_attempt': 1},
                                         {'quota_attempt': True}, {'retry_until': 'invalid'}])
    def test_invalid_retry_state_does_not_provision(self, payload):
        service = WebhookService()
        with patch.object(service, '_ensure_runner') as create, pytest.raises(ValueError):
            service.provision_from_task(dict(TASK_BODY, **payload))
        create.assert_not_called()
