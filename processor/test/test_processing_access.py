"""Flask routes and authentication, with all outbound transport prohibited."""
import importlib
import os
import socket
import sys
import unittest
import json
import logging
import tempfile
import time
from types import SimpleNamespace as NS
from pathlib import Path
from contextlib import ExitStack
from unittest.mock import patch, Mock

os.environ['JOB_CLEAN_ENABLED'] = ''
os.environ['PREFECT_SERVER_ANALYTICS_ENABLED'] = 'false'
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from flask import Flask, g
import openapi_client as dm
from openapi_client.rest import RESTResponse
from urllib3 import HTTPResponse
from processor import access
from processor.process.base import store_output_as_file
from processor.process import base
from processor.process.kommonitor.km_indicator_sum import KmIndicatorSum
from pygeoapi_prefect import manager as prefect_manager
from pygeoapi_prefect.schemas import ExecuteRequest
from pygeoapi.process.base import JobNotFoundError, JobResultNotFoundError


def source_data(ids, value=10, date='2000-01-01'):
    return {'type': 'FeatureCollection', 'features': [
        {'type': 'Feature', 'id': key, 'properties': {'ID': key, 'fid': key,
         'validStartDate': date, 'validEndDate': None, 'DATE_2021-01-01': value},
         'geometry': {'type': 'Point', 'coordinates': [7, 51]}} for key in ids]}


class PolicyIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.environment = patch.dict(os.environ, {'PROCESS_RESULTS_DIR': self.directory.name,
                                                   'PROCESS_DM_CONTEXT_MODE': 'request',
                                                   'KOMMONITOR_DATA_MANAGEMENT_URL': 'http://dm.test/management/'})
        self.environment.start()
        self.context = Flask(__name__).test_request_context(headers={'Authorization': 'Bearer test-only'})
        self.context.push()
        g.user_id = 'A'
        g.verified_identity = True
        g.identity_expires = time.time() + 3600
        g.bearer = 'test-only'
        g.roles = ['kommonitor-creator']
        g.identity_claims = {'realm_roles': g.roles, 'resource_roles': {}, 'groups': []}
        self.network = patch.object(socket.socket, 'connect', side_effect=AssertionError('external test network prohibited'))
        self.network.start()
        self.ids = ['X', 'Y']
        self.value = 10
        self.date = '2000-01-01'
        self.status = 200
        self.source_headers = {}
        self.effects = []
        self.http = patch('openapi_client.rest.RESTClientObject.request', side_effect=self.response)
        self.http.start()
        self.policy = access.ProcessingAccessPolicy()
        self.manager = object.__new__(prefect_manager.PrefectManager)
        self.manager.access_policy = self.policy
        self.request = ExecuteRequest(inputs={})
        self.policy.bind('SingleExport', self.request)
        self.binding = self.request.properties['access']
        self.create_result('one')
        self.transport = patch.object(prefect_manager.anyio, 'run', side_effect=self.prefect)
        self.transport.start()

    def tearDown(self):
        self.transport.stop()
        self.http.stop()
        self.network.stop()
        self.context.pop()
        self.environment.stop()
        self.directory.cleanup()

    def response(self, method, url, **kwargs):
        return RESTResponse(HTTPResponse(body=json.dumps(source_data(self.ids, self.value, self.date)).encode(),
                            status=self.status, headers={'Content-Type': 'application/json', **self.source_headers}))

    def create_result(self, job):
        client = access.make_client(self.binding)
        client.call_api('GET', client.configuration.host.rstrip('/') + '/indicators/i/s')
        flow = 'pygeoapi_job_' + job
        descriptor = store_output_as_file.fn(flow, {'status': 'successful'}, logging.getLogger('test'))
        access.bound_file(job, 'export_data.zip', must_exist=False).write_bytes(b'controlled-zip-bytes')
        access.write_manifest(job, self.binding, client, {'export_data.zip': 'application/zip',
                              'result-' + flow + '.json': 'application/json'})
        state = Mock(message='sensitive source must not appear in status')
        state.result.return_value = descriptor
        self.record = NS(name=flow, id=job, flow_id='flow',
                         parameters={'job_id': job, 'execution_request': self.request.model_dump(by_alias=True)},
                         state_type=prefect_manager.StateType.COMPLETED, state=state,
                         created=None, start_time=None, end_time=None)
        self.job = job

    def prefect(self, fn, *args):
        if fn is prefect_manager._get_prefect_flow_run:
            return self.record, NS(name='single_export')
        if fn is prefect_manager._get_prefect_flow_runs:
            return [self.record]
        if fn is prefect_manager._get_prefect_flow:
            return NS(name='single_export')
        deployment = NS(name='pygeoapi_schedule_schedule', flow_id='flow', parameters={
            'job_id': '', 'execution_request': self.request.model_dump(by_alias=True)},
            created=None, updated=None, status='READY',
            schedules=[NS(active=True, schedule=NS(cron='0 0 * * *'))])
        if fn is prefect_manager._get_prefect_deployment:
            return deployment, NS(name='single_export'), [self.record]
        if fn is prefect_manager._get_prefect_deployments:
            return [deployment]
        if fn is prefect_manager._get_prefect_flow_runs_for_deployment:
            return [self.record]
        if fn is prefect_manager._trigger_prefect_flow_run_for_deployment:
            self.effects.append('trigger')
            return NS(name='pygeoapi_job_triggered', parameters={'job_id': 'triggered'})
        if fn is prefect_manager._delete_prefect_deployment:
            self.effects.append('delete')
            return deployment
        if fn is prefect_manager._delete_prefect_flow_run:
            self.effects.append('delete-job')
            return self.record
        raise AssertionError('Unexpected Prefect effect')

    def test_owner_reads_result_resource_file_and_list(self):
        self.assertEqual(self.manager.get_job_result('one')[1]['status'], 'successful')
        self.assertEqual(self.manager.get_job_result_resource('one', 'result-pygeoapi_job_one.json')[0], 'application/json')
        path, mime = self.manager.get_authorized_file('one', 'export_data.zip')
        self.assertEqual(path.read_bytes(), b'controlled-zip-bytes')
        self.assertEqual(mime, 'application/zip')
        self.assertEqual(self.manager.get_jobs()['numberMatched'], 1)
        self.assertIsNone(self.manager.get_job('one')['message'])

    def test_foreign_and_anonymous_denied_before_output_deserialization(self):
        for owner in ('B', None):
            with self.subTest(owner=owner):
                g.user_id = owner
                self.record.state.result.reset_mock()
                with self.assertRaises(JobNotFoundError):
                    self.manager.get_job_internal('one', include_output=True)
                self.record.state.result.assert_not_called()
                self.assertEqual(self.manager.get_jobs()['numberMatched'], 0)
                with self.assertRaises(JobNotFoundError):
                    self.manager.delete_job('one')

    def test_revoked_indicator_contribution_denies_all_old_paths_but_new_run_works(self):
        self.ids = ['X']
        for operation in (lambda: self.manager.get_job('one'), lambda: self.manager.get_job_result('one'),
                          lambda: self.manager.get_authorized_file('one', 'export_data.zip'),
                          lambda: self.manager.get_job_result_resource('one', 'result-pygeoapi_job_one.json')):
            with self.assertRaises((JobNotFoundError, JobResultNotFoundError)):
                operation()
        self.assertEqual(self.manager.get_jobs()['numberMatched'], 0)
        self.create_result('two')
        self.assertEqual(self.manager.get_job('two')['status'], 'successful')

    def test_changed_values_and_additional_rights_do_not_revoke_history(self):
        self.ids.append('Z')
        self.value = 99
        self.assertEqual(self.manager.get_job('one')['status'], 'successful')

    def test_record_version_is_required(self):
        self.date = '2022-01-01'
        with self.assertRaises(JobNotFoundError):
            self.manager.get_job('one')

    def private_source(self):
        self.source_headers = {
            'X-KomMonitor-Indicator-Join-Id': 'join-one',
            'X-KomMonitor-Private-Result-Generation': '1',
            'X-KomMonitor-Private-Result-Revision': '11111111-1111-4111-8111-111111111111'}
        self.create_result('one')

    def assert_old_artifact_denied(self):
        for operation in (lambda: self.manager.get_job('one'),
                          lambda: self.manager.get_job_result('one'),
                          lambda: self.manager.get_authorized_file('one', 'export_data.zip'),
                          lambda: self.manager.get_job_result_resource('one', 'result-pygeoapi_job_one.json')):
            with self.subTest(operation=operation), self.assertRaises((JobNotFoundError, JobResultNotFoundError)):
                operation()
        self.assertEqual(self.manager.get_jobs()['numberMatched'], 0)

    def test_private_revision_replacement_denies_old_artifacts_and_new_run_works(self):
        self.private_source()
        self.source_headers['X-KomMonitor-Private-Result-Revision'] = '22222222-2222-4222-8222-222222222222'
        # Same IDs, record versions and dates deliberately distinguish revisions
        # from the existing contribution-subset check.
        self.assert_old_artifact_denied()
        self.create_result('two')
        self.assertEqual(self.manager.get_job('two')['status'], 'successful')

    def test_private_generation_replacement_denies_old_artifacts(self):
        self.private_source()
        self.source_headers['X-KomMonitor-Private-Result-Generation'] = '2'
        self.assert_old_artifact_denied()

    def test_private_join_replacement_denies_old_artifacts(self):
        self.private_source()
        self.source_headers['X-KomMonitor-Indicator-Join-Id'] = 'join-two'
        self.assert_old_artifact_denied()

    def test_stable_private_binding_keeps_changed_values_nodata_and_extra_rights(self):
        self.private_source()
        for value in (99, None):
            with self.subTest(value=value):
                self.value = value
                self.ids = ['X', 'Y', 'Z']
                self.assertEqual(self.manager.get_job_result('one')[1]['status'], 'successful')
                self.assertEqual(self.manager.get_jobs()['numberMatched'], 1)

    def test_missing_original_private_origin_is_not_reconstructed_from_current_read(self):
        self.private_source()
        path = access.job_directory('one') / '.access.json'
        original = json.loads(path.read_text())
        for field in ('r7', 'sourceJoinId', 'privateResultGeneration', 'privateResultRevision'):
            with self.subTest(field=field):
                manifest = json.loads(json.dumps(original))
                if field == 'r7':
                    manifest['reads'][0].pop('r7')
                else:
                    manifest['reads'][0]['r7']['source'].pop(field)
                path.write_text(json.dumps(manifest))
                self.assert_old_artifact_denied()

    def test_partial_private_origin_cannot_be_captured_as_unmarked(self):
        headers = {
            'X-KomMonitor-Indicator-Join-Id': 'join-one',
            'X-KomMonitor-Private-Result-Generation': '1',
            'X-KomMonitor-Private-Result-Revision': '11111111-1111-4111-8111-111111111111'}
        for missing in headers:
            with self.subTest(missing=missing):
                self.source_headers = {key: value for key, value in headers.items() if key != missing}
                client = access.make_client(self.binding)
                with self.assertRaises(PermissionError):
                    client.call_api('GET', client.configuration.host.rstrip('/') + '/indicators/i/s')

    def test_lost_current_private_headers_deny_old_artifacts(self):
        self.private_source()
        self.source_headers = {}
        self.assert_old_artifact_denied()

    def test_private_headers_do_not_backfill_old_unmarked_source(self):
        self.source_headers = {
            'X-KomMonitor-Indicator-Join-Id': 'join-one',
            'X-KomMonitor-Private-Result-Generation': '1',
            'X-KomMonitor-Private-Result-Revision': '11111111-1111-4111-8111-111111111111'}
        self.assert_old_artifact_denied()

    def test_private_preflight_keeps_new_job_and_schedule_visible_without_artifact_backfill(self):
        self.private_source()
        self.binding['planned_reads'] = [{'path': '/indicators/i/s', 'digest': 'preflight', 'contributions': []}]
        self.create_result('one')
        self.assertEqual(self.manager.get_job('one')['status'], 'successful')
        self.assertEqual(self.manager.get_schedules()['numberMatched'], 1)
        # A schedule is a future request, not an old completed artifact.
        self.source_headers['X-KomMonitor-Private-Result-Revision'] = '22222222-2222-4222-8222-222222222222'
        self.assert_old_artifact_denied()
        self.assertEqual(self.manager.trigger_flow_from_schedule('schedule'), 'triggered')
        self.create_result('two')
        self.assertEqual(self.manager.get_job('two')['status'], 'successful')

    def test_dm_failure_and_missing_old_manifest_stay_closed(self):
        self.status = 503
        with self.assertRaises(JobNotFoundError):
            self.manager.get_job('one')
        self.status = 200
        (access.job_directory('one') / '.access.json').unlink()
        with self.assertRaises(JobNotFoundError):
            self.manager.get_job('one')
        for state in (prefect_manager.StateType.SCHEDULED, prefect_manager.StateType.RUNNING):
            self.record.state_type = state
            self.assertIn(self.manager.get_job('one')['status'], ('accepted', 'running'))

    def test_provider_and_filename_rejected_before_file_loading(self):
        descriptor = self.record.state.result.return_value
        descriptor['providers']['file_storage_provider'] = {'type': 'Block', 'basepath': '/other'}
        with patch.object(self.policy, 'file') as file:
            with self.assertRaises(JobResultNotFoundError):
                self.manager.get_job_result('one')
            file.assert_not_called()
        for name in ('../foreign', '/tmp/foreign', 'dir/foreign', 'dir\\foreign', '.access.json'):
            with self.subTest(name=name), self.assertRaises(JobNotFoundError):
                self.manager.get_authorized_file('one', name)

    def test_symlink_escape_is_rejected(self):
        file = access.bound_file('one', 'export_data.zip')
        file.unlink()
        target = Path(self.directory.name) / 'foreign.zip'
        target.write_bytes(b'foreign')
        file.symlink_to(target)
        with self.assertRaises(JobNotFoundError):
            self.manager.get_authorized_file('one', 'export_data.zip')

    def test_public_manifest_is_explicit_and_works_anonymously(self):
        self.context.pop()
        self.context = Flask(__name__).test_request_context()
        self.context.push()
        self.request = ExecuteRequest(inputs={})
        self.policy.bind('SingleExport', self.request)
        self.binding = self.request.properties['access']
        self.create_result('public')
        self.assertIsNone(access.make_client(self.binding).configuration.access_token)
        self.assertEqual(self.manager.get_job('public')['status'], 'successful')
        with self.assertRaises(JobNotFoundError):
            self.manager.delete_job('public')
        self.request.properties = {'user_id': None}
        self.record.parameters['execution_request'] = self.request.model_dump()
        with self.assertRaises(JobNotFoundError):
            self.manager.get_job('public')

    def test_owner_delete_uses_bound_directory_and_removes_only_own_results(self):
        other = Path(self.directory.name) / 'unrelated'
        other.mkdir()
        (other / 'keep.txt').write_text('preserve')
        self.assertTrue(self.manager.delete_job('one'))
        self.assertFalse(access.job_directory('one').exists())
        self.assertTrue((other / 'keep.txt').is_file())
        self.assertEqual(self.effects, ['delete-job'])

    def test_no_credentials_in_parameters_and_no_unverified_caller_context(self):
        request = ExecuteRequest(inputs={'access_token': 'test-only'})
        with self.assertRaises(ValueError):
            self.policy.bind('SingleExport', request)
        with self.assertRaises(PermissionError):
            access.validate_binding(ExecuteRequest(inputs={}, properties={'user_id': 'B'}))
        payload = self.request.model_dump_json()
        self.assertNotIn('test-only', payload)

    def test_schedule_same_policy_owner_foreign_trigger_delete_list_and_dm_failure(self):
        self.binding['planned_reads'] = [{'path': '/indicators/i/s', 'digest': 'provenance-only', 'contributions': []}]
        self.assertEqual(self.manager.get_schedules()['numberMatched'], 1)
        self.assertEqual(self.manager.trigger_flow_from_schedule('schedule'), 'triggered')
        self.assertTrue(self.manager.delete_schedule('schedule'))
        self.effects.clear()
        g.user_id = 'B'
        self.assertEqual(self.manager.get_schedules()['numberMatched'], 0)
        for operation in (lambda: self.manager.get_schedule('schedule'),
                          lambda: self.manager.trigger_flow_from_schedule('schedule'),
                          lambda: self.manager.delete_schedule('schedule')):
            with self.assertRaises(prefect_manager.ScheduleNotFoundError):
                operation()
        self.assertEqual(self.effects, [])
        g.user_id = 'A'
        self.status = 503
        with self.assertRaises(prefect_manager.ScheduleNotFoundError):
            self.manager.trigger_flow_from_schedule('schedule')
        self.assertEqual(self.effects, [])

    def test_real_policy_keeps_server_A_despite_B_caller_fields(self):
        with patch.object(self.manager, '_execute', return_value=('new', 'text/plain', {}, prefect_manager.JobStatus.successful, {})) as execute:
            self.manager.execute_process('SingleExport', {'user_id': 'B', 'owner': 'B', 'public': True})
        request = execute.call_args.kwargs['execution_request']
        self.assertEqual(request.properties['user_id'], 'A')
        self.assertEqual(request.properties['access']['mode'], 'private')
        self.assertNotIn('test-only', request.model_dump_json())

    def test_actual_flask_job_result_resource_and_file_routes(self):
        module = importlib.import_module('processor.app')
        def authorize(*args, **kwargs):
            g.user_id = 'A'
            g.verified_identity = True
            g.identity_expires = time.time() + 3600
            g.bearer = 'test-only'
            return True
        with patch.object(module.api_, 'manager', self.manager), \
             patch.object(module.require_oauth, 'acquire_token', side_effect=authorize):
            client = module.APP.test_client()
            response = client.get('/jobs/one/results?f=json')
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json, {'status': 'successful'})
            self.assertEqual(client.get('/jobs/one/results/result-pygeoapi_job_one.json').json, {'status': 'successful'})
            for route in ('/exports/one', '/results/pygeoapi_job_one/export_data.zip'):
                self.assertEqual(client.get(route).data, b'controlled-zip-bytes')
            self.ids = ['X']
            for route in ('/jobs/one/results?f=json', '/jobs/one/results/result-pygeoapi_job_one.json',
                          '/exports/one', '/results/pygeoapi_job_one/export_data.zip'):
                self.assertEqual(client.get(route).status_code, 404)

    def test_worker_renewal_is_subject_bound_and_never_uses_public_fallback(self):
        worker_binding = dict(self.binding, dm_context_mode='exchange')
        expected = {'active': True, 'sub': 'A', 'exp': time.time() + 60,
                    'realm_access': {'roles': ['kommonitor-creator']}}
        def response(document):
            value = Mock()
            value.json.return_value = document
            return value
        for identity, accepted in ((expected, True),
                                   (dict(expected, sub='B'), False),
                                   (dict(expected, exp=time.time() - 10), False),
                                   (dict(expected, realm_access={'roles': ['kommonitor-creator', 'global-admin']}), False)):
            with self.subTest(identity=identity['sub'], accepted=accepted), \
                 patch.object(access, 'has_request_context', return_value=False), \
                 patch('requests.post', side_effect=[response({'access_token': 'renewed-test-only'}), response(identity)]) as post:
                if accepted:
                    self.assertEqual(access.private_token(worker_binding), 'renewed-test-only')
                else:
                    with self.assertRaises(PermissionError):
                        access.private_token(worker_binding)
                self.assertEqual(post.call_args_list[0].kwargs['data']['requested_subject'], 'A')
        with patch.object(access, 'has_request_context', return_value=False), \
             patch('requests.post', side_effect=RuntimeError('controlled failure')):
            with self.assertRaises(PermissionError):
                access.make_client(worker_binding)
        # Current, legitimate added rights do not invalidate historical results.
        g.identity_claims['realm_roles'] = ['kommonitor-creator', 'new-viewer']
        identity = dict(expected, realm_access={'roles': g.identity_claims['realm_roles']})
        with patch.dict(os.environ, {'PROCESS_DM_CONTEXT_MODE': 'exchange'}), \
             patch('requests.post', side_effect=[response({'access_token': 'current-test-only'}), response(identity)]):
            self.assertEqual(access.private_token(worker_binding), 'current-test-only')

    def test_request_mode_without_valid_request_context_never_exchanges(self):
        self.assertEqual(self.binding['dm_context_mode'], 'request')
        self.assertEqual(access.private_token(self.binding), 'test-only')
        with patch.object(access, 'has_request_context', return_value=False), patch('requests.post') as post:
            with self.assertRaises(PermissionError):
                access.private_token(self.binding)
            post.assert_not_called()
        g.identity_expires = time.time() - 1
        with patch('requests.post') as post:
            with self.assertRaises(PermissionError):
                access.private_token(self.binding)
            post.assert_not_called()

    def test_computation_boundary_keeps_private_context_and_records_reads(self):
        request = ExecuteRequest(inputs={'target_indicator_id': 'target'})
        self.policy.bind('KmIndicatorSum', request)
        self.policy.bind_processor(object.__new__(KmIndicatorSum), request)
        values = [{'applicableSpatialUnit': 's', 'indicatorValues': [
            {'spatialReferenceKey': 'X', 'valueMapping': [{'timestamp': '2021-01-01', 'indicatorValue': 20}]}]}]
        summary = NS(summary=[], mark_failed_job=Mock(), add_data_management_api_error=Mock())
        def run(config, logger, data_management_client):
            self.assertEqual(data_management_client.configuration.access_token, 'test-only')
            dm.IndicatorsApi(data_management_client).get_indicator_by_spatial_unit_id_and_id_without_preload_content('i', 's')
            return prefect_manager.JobStatus.successful, NS(values=values), summary
        def update(controller, **kwargs):
            self.assertEqual(controller.api_client.configuration.access_token, 'test-only')
            return NS(status_code=200)
        with ExitStack() as stack:
            stack.enter_context(patch.object(base, 'runtime', NS(flow_run=NS(name='pygeoapi_job_calculation', id='calculation'))))
            for name in ('setup_logging', 'format_inputs', 'data_management_client', 'store_output_as_file', 'close_logging'):
                stack.enter_context(patch.object(base, name, getattr(base, name).fn))
            updater = stack.enter_context(patch.object(dm.IndicatorsApi, 'update_indicator_as_body_with_http_info', autospec=True, side_effect=update))
            # This old private calculation has neither a server-bound private
            # target nor a real source-join response header. r7 must close before
            # its former legacy PUT, while retaining the actual read/actor path.
            with self.assertRaises(PermissionError):
                base.KommonitorProcess.execute_process_flow(run, 'calculation', request)
            updater.assert_not_called()
        self.assertFalse((access.job_directory('calculation') / '.access.json').exists())
        self.assertEqual(logging.getLogger('kommonitor.job.pygeoapi_job_calculation').handlers, [])


class AuthenticationTests(unittest.TestCase):
    def test_valid_A_role_preserved_invalid_expired_and_unpermitted_public_rejected(self):
        from processor.auth import KomMonitorIntrospectTokenValidator
        from authlib.oauth2.rfc6750 import InvalidTokenError
        app = Flask(__name__)
        app.add_url_rule('/processes/<process_id>/execution', endpoint='execute_process_jobs')
        validator = KomMonitorIntrospectTokenValidator()
        for active, expiry, roles, accepted in (
            (True, time.time() + 60, ['kommonitor-creator'], True),
            (False, time.time() + 60, ['kommonitor-creator'], False),
            (True, time.time() - 1, ['kommonitor-creator'], False),
            (True, time.time() + 60, ['kommonitor-viewer'], False)):
            with self.subTest(active=active, roles=roles, accepted=accepted), \
                 app.test_request_context('/processes/SingleExport/execution', headers={'Authorization': 'Bearer test-only'}):
                token = {'active': active, 'sub': 'A', 'exp': expiry, 'username': 'test-A', 'realm_access': {'roles': roles}}
                response = Mock(content=b'introspection-response')
                response.json.return_value = token
                with patch('requests.post', return_value=response):
                    validator.introspect_token('test-only')
                if accepted:
                    validator.validate_token(token, [], None)
                    self.assertEqual(g.user_id, 'A')
                    self.assertEqual(g.bearer, 'test-only')
                    self.assertEqual(g.token, b'introspection-response')
                else:
                    with self.assertRaises(InvalidTokenError):
                        validator.validate_token(token, [], None)


class RouteRegressionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Import real frameworks and app. No Prefect, DM or identity server is contacted.
        with patch.object(socket.socket, 'connect', side_effect=AssertionError('external test network prohibited')):
            cls.module = importlib.import_module('processor.app')
        cls.app = cls.module.APP
        cls.app.config['TESTING'] = False
        cls.client = cls.app.test_client()

    def authorize(self):
        def call(*args, **kwargs):
            from flask import g
            g.user_id = 'A'
            g.roles = ['kommonitor-creator']
            g.verified_identity = True
            g.bearer = 'test-only-placeholder'
            return True
        return patch.object(self.module.require_oauth, 'acquire_token', side_effect=call)

    def test_unbound_results_path_cannot_open_file(self):
        from pygeoapi.process.base import JobNotFoundError
        with self.authorize(), \
             patch.object(self.module, 'send_from_directory', return_value=self.app.response_class(b'private')), \
             patch.object(self.module.api_.manager, 'get_authorized_file', side_effect=JobNotFoundError(), create=True):
            response = self.client.get('/results/unbound.txt')
        self.assertEqual(response.status_code, 404)
        self.assertNotIn(b'private', response.data)

    def test_real_result_resource_route_returns_existing_bytes(self):
        with self.authorize(), \
             patch.object(self.module.api_.manager, 'get_job_result_resource', return_value=('application/json', b'{"ok":true}'), create=True):
            response = self.client.get('/jobs/one/results/result-one.json')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json, {'ok': True})

    def test_invalid_expired_and_forbidden_role_rejected_by_real_oauth_route(self):
        for active, expiry, roles in ((False, time.time() + 60, ['kommonitor-creator']),
                                      (True, time.time() - 10, ['kommonitor-creator']),
                                      (True, time.time() + 60, ['kommonitor-viewer'])):
            reply = Mock(content=b'introspection-response')
            reply.json.return_value = {'active': active, 'sub': 'A', 'username': 'test-A', 'exp': expiry,
                                       'realm_access': {'roles': roles}}
            with self.subTest(active=active, roles=roles), patch('requests.post', return_value=reply), \
                 patch.object(self.module.api_.manager, 'get_job') as job:
                result = self.client.get('/exports/one', headers={'Authorization': 'Bearer test-only'})
                self.assertEqual(result.status_code, 401)
                job.assert_not_called()


if __name__ == '__main__':
    unittest.main()
