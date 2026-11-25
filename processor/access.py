"""One access boundary for request identity, DM provenance and local job files.

Prefect parameters and its API are trusted server storage, never a public input
channel. Only bind() creates execution contexts. Bearers remain request-local;
deployed workers renew the bound person's existing exchange and verify its sub.
DM remains the authority for current visibility. Content digests are provenance,
not a historical-value equality rule.
"""
import hashlib
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import urlsplit
from contextlib import contextmanager

try:
    from . import private_results
except ImportError:
    import private_results

import requests
from flask import g, has_request_context
from openapi_client import ApiClient, Configuration
from pygeoapi.process.base import JobNotFoundError
from pygeoapi_prefect.process.base import ScheduleNotFoundError

PUBLIC_PROCESSES = {'SingleExport', 'MultipleExport', 'SpatialUnitExport'}
PREFIX = 'pygeoapi_job_'
SAFE_ID = re.compile(r'^[A-Za-z0-9_-]{1,120}$')
SECRET_KEYS = {'token', 'access_token', 'refresh_token', 'authorization', 'bearer',
               'password', 'client_secret', 'credentials', 'api_key', 'apikey', 'secret'}
PRIVATE_SOURCE_HEADERS = {'x-kommonitor-private-result-generation',
                          'x-kommonitor-private-result-revision'}
SOURCE_BINDING_FIELDS = ('sourceJoinId', 'privateResultGeneration', 'privateResultRevision')


def has_private_source_headers(headers):
    return any(str(key).lower() in PRIVATE_SOURCE_HEADERS for key in headers)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                    default=str).encode()).hexdigest()


def reject_credentials(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if str(key).lower() in SECRET_KEYS:
                raise ValueError('Credentials are not process inputs')
            reject_credentials(item)
    elif isinstance(value, list):
        for item in value:
            reject_credentials(item)


def result_root():
    return Path(os.getenv('PROCESS_RESULTS_DIR', '/tmp')).resolve()


def job_directory(job_id):
    if not SAFE_ID.fullmatch(job_id):
        raise JobNotFoundError()
    root = result_root()
    path = root / (PREFIX + job_id)
    # Refuse symlinks even within the root. Each directory belongs to one job.
    if path.is_symlink() or path.resolve().parent != root:
        raise JobNotFoundError()
    return path


def bound_file(job_id, filename, must_exist=True):
    directory = job_directory(job_id)
    relative = Path(filename)
    if relative.is_absolute() or len(relative.parts) != 1 or filename in ('.', '..') or '\\' in filename:
        raise JobNotFoundError()
    path = directory / relative
    if path.is_symlink() or path.resolve().parent != directory.resolve():
        raise JobNotFoundError()
    if must_exist and not path.is_file():
        raise JobNotFoundError()
    return path


def validate_binding(execution_request, verify_code=False):
    properties = execution_request.properties
    binding = properties.get('access', {})
    if binding.get('version') != 1 or binding.get('inputs_digest') != digest(
            execution_request.model_dump(by_alias=True, exclude_none=True).get('inputs', {})):
        raise PermissionError('Missing verified execution context')
    if binding.get('mode') == 'private':
        if not binding.get('owner') or properties.get('user_id') != binding['owner'] or binding.get('kind') != 'personal':
            raise PermissionError('Invalid private execution context')
    elif binding.get('mode') != 'public' or binding.get('process') not in PUBLIC_PROCESSES or binding.get('owner') is not None:
        raise PermissionError('Invalid public execution context')
    if verify_code:
        root = Path(__file__).resolve().parent
        if not binding.get('code'):
            raise PermissionError('Missing processor source binding')
        for relative, expected in binding['code'].items():
            path = root / relative
            if Path(relative).is_absolute() or not path.resolve().is_relative_to(root) or path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
                raise PermissionError('Processor source differs from queued request')
    return binding


def private_token(binding):
    """Use the actual request bearer, or renew only the bound personal subject.

    No credentials or token values are persisted. The operator must demonstrate
    the existing Realm exchange capability for both API and deployed worker.
    """
    if binding.get('mode') != 'private' or binding.get('kind') != 'personal' or not binding.get('owner'):
        raise PermissionError('Private context required')
    request_bound = (has_request_context() and g.get('verified_identity') and
                     g.get('user_id') == binding['owner'] and g.get('identity_expires', 0) > time.time())
    mode = binding.get('dm_context_mode')
    if mode not in {'exchange', 'request'}:
        raise PermissionError('Invalid DM context configuration')
    if mode == 'request':
        if not request_bound or not g.get('bearer'):
            raise PermissionError('Valid request context required; exchange is not enabled for this execution')
        return g.bearer
    try:
        from . import auth as identity_config
    except ImportError:
        import auth as identity_config
    client_id = identity_config.KC_CLIENT_ID
    secret = identity_config.KC_CLIENT_SECRET
    endpoint = (identity_config.KC_URL + '/realms/' + identity_config.KC_REALM_NAME +
                '/protocol/openid-connect/token')
    try:
        response = requests.post(endpoint, data={
            'client_id': client_id, 'client_secret': secret,
            'grant_type': 'urn:ietf:params:oauth:grant-type:token-exchange',
            'audience': os.getenv('KC_TARGET_CLIENT_ID', 'kommonitor-data-management'),
            'requested_subject': binding['owner']}, timeout=20)
        response.raise_for_status()
        token = response.json()['access_token']
        check = requests.post(endpoint + '/introspect',
                              data={'token': token, 'token_type_hint': 'access_token'},
                              auth=(client_id, secret), timeout=20)
        check.raise_for_status()
        identity = check.json()
        roles = identity.get('realm_access', {}).get('roles', [])
        allowed = identity_config.ALLOWED_ROLES
        if not identity.get('active') or identity.get('sub') != binding['owner'] or identity.get('exp', 0) <= time.time() or not any(role.endswith(allowed) for role in roles):
            raise PermissionError()
        # A current request may legitimately have gained reader rights. Its
        # exchange is bounded by the current verified claims. A worker has only
        # the originally bound delegation and may not add technical capabilities.
        original = g.get('identity_claims') if request_bound else binding.get('identity_claims')
        if not original:
            raise PermissionError()
        if not set(roles).issubset(original['realm_roles']) or not set(identity.get('groups', [])).issubset(original['groups']):
            raise PermissionError()
        for name, resource in identity.get('resource_access', {}).items():
            if not set(resource.get('roles', [])).issubset(original['resource_roles'].get(name, [])):
                raise PermissionError()
        return token
    except Exception:
        # HTTP exceptions may include request bodies or credentials. Never surface them.
        raise PermissionError('Bound execution identity could not be renewed') from None


def readable_contributions(document):
    """Record identifiers, record/lifespan and value dates, never copy data values."""
    contributions = set()
    def visit(value):
        if isinstance(value, list):
            for item in value:
                visit(item)
        elif isinstance(value, dict):
            if value.get('type') == 'Feature' and value.get('properties', {}).get('ID') is None:
                raise PermissionError('Feature provenance has no business identifier')
            properties = value.get('properties', value)
            identifier = properties.get('ID', properties.get('spatialReferenceKey'))
            if identifier is not None:
                dates = sorted(key for key in properties if key.startswith('DATE_'))
                dates += sorted(str(item['timestamp']) for item in properties.get('valueMapping', []) if 'timestamp' in item)
                # Feature versions/lifespans matter; historical numeric values do not.
                version = [str(properties.get('fid', value.get('id', ''))),
                           str(properties.get('validStartDate', '')), str(properties.get('validEndDate', ''))]
                contributions.add(json.dumps([str(identifier), version, dates], separators=(',', ':')))
            else:
                for child in value.values():
                    if isinstance(child, (list, dict)):
                        visit(child)
    visit(document)
    return sorted(contributions)


def still_readable(previous, current):
    current_by_identity = {}
    for item in current:
        identifier, version, dates = json.loads(item)
        current_by_identity[(identifier, tuple(version))] = set(dates)
    for item in previous:
        identifier, version, dates = json.loads(item)
        if not set(dates).issubset(current_by_identity.get((identifier, tuple(version)), set())) or (identifier, tuple(version)) not in current_by_identity:
            return False
    return True


def refine_contributions(observation, frame):
    """Retain source record identity while narrowing to the actual export selection."""
    selected = []
    rows = frame.to_dict('records')
    columns = set(frame.columns)
    for item in observation['contributions']:
        identifier, version, dates = json.loads(item)
        for row in rows:
            if str(row.get('ID')) != identifier:
                continue
            if 'fid' in row and str(row['fid']) != version[0]:
                continue
            if str(row.get('validStartDate', '')) != version[1] or str(row.get('validEndDate', '')) != version[2]:
                continue
            selected.append(json.dumps([identifier, version, [date for date in dates if date in columns]], separators=(',', ':')))
            break
    observation['contributions'] = sorted(set(selected))


class ProvenanceClient(ApiClient):
    """Track all built-in DM JSON reads, including computational helper callers."""
    def __init__(self, configuration):
        super().__init__(configuration)
        self.reads = []
        self.capture_invalid = False
        self._policy_depth = 0

    @contextmanager
    def policy_read(self):
        self._policy_depth += 1
        try:
            yield
        finally:
            self._policy_depth -= 1

    def call_api(self, method, url, *args, **kwargs):
        origin = self.configuration.host.rstrip('/')
        if not url.startswith(origin + '/'):
            raise PermissionError('Unexpected DM provider')
        # No producer header can reach a source read, including custom callers.
        if method.upper() == 'GET':
            headers = kwargs.get('header_params', args[0] if args else {}) or {}
            if any(str(k).lower() == 'x-kommonitor-producer-authorization' for k in headers):
                raise PermissionError('Producer credential is not a read credential')
        kwargs.setdefault('_request_timeout', (5, 20))
        response = super().call_api(method, url, *args, **kwargs)
        if method.upper() == 'GET' and not self._policy_depth:
            response.read()
            if not 200 <= response.status < 300:
                raise PermissionError('DM source is not readable')
            try:
                data = json.loads(response.data)
            except (ValueError, TypeError):
                raise PermissionError('DM source provenance is not JSON') from None
            observation = {'path': url[len(origin):], 'digest': digest(data),
                           'contributions': readable_contributions(data)}
            try:
                observation['r7'] = private_results.capture(observation['path'], data, response.getheaders())
            except Exception:
                if has_private_source_headers(response.getheaders()):
                    raise PermissionError('Incomplete private source provenance') from None
                # Existing exports keep their original boundary. A private persister
                # rejects any unrecognized dynamic read instead of inventing provenance.
                self.capture_invalid = True
            self.reads.append(observation)
        return response


def make_client(binding):
    token = private_token(binding) if binding['mode'] == 'private' else None
    return ProvenanceClient(Configuration(host=os.getenv('KOMMONITOR_DATA_MANAGEMENT_URL',
                                                        'http://localhost:8085/management/').rstrip('/'), access_token=token))


def write_manifest(job_id, binding, client, files):
    directory = job_directory(job_id)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    manifest = {'version': 1, 'job': job_id, 'binding': binding, 'reads': client.reads,
                'files': {name: {'mime': mime, 'sha256': hashlib.sha256(bound_file(job_id, name).read_bytes()).hexdigest()}
                          for name, mime in files.items()}}
    temporary = directory / '.access.tmp'
    temporary.write_text(json.dumps(manifest, sort_keys=True), encoding='utf-8')
    temporary.chmod(0o600)
    temporary.replace(directory / '.access.json')


class ProcessingAccessPolicy:
    """Installed into the existing manager by the PA, shared by every read/effect."""
    def bind(self, process_id, execution_request, schedule=False):
        inputs = execution_request.model_dump(by_alias=True, exclude_none=True).get('inputs', {})
        reject_credentials(inputs)
        owner = g.get('user_id') if has_request_context() and g.get('verified_identity') else None
        if owner is None and (schedule or process_id not in PUBLIC_PROCESSES):
            raise PermissionError('Verified execution identity required')
        # An invalid supplied Authorization must never degrade to an anonymous export.
        if has_request_context():
            from flask import request
            if request.headers.get('Authorization') and not owner:
                raise PermissionError('Verified execution identity required')
        binding = {'version': 1, 'process': process_id, 'owner': owner,
                   'mode': 'private' if owner else 'public', 'kind': 'personal' if owner else 'public-only',
                   'inputs_digest': digest(inputs)}
        if owner:
            binding['identity_claims'] = g.get('identity_claims')
            binding['dm_context_mode'] = os.getenv('PROCESS_DM_CONTEXT_MODE', 'exchange')
            if binding['dm_context_mode'] not in {'request', 'exchange'}:
                raise PermissionError('Invalid DM context configuration')
        private_results.bind_targets(binding, inputs)
        execution_request.properties = {'user_id': owner, 'access': binding}
        binding['planned_reads'] = self.prepare_sources(execution_request, binding)

    def bind_processor(self, processor, execution_request):
        import inspect
        self.bind_processor_source(Path(inspect.getfile(processor.__class__)), execution_request)

    def bind_processor_source(self, source, execution_request):
        root = Path(__file__).resolve().parent
        selected = source.resolve()
        if not selected.is_relative_to(root):
            raise PermissionError('Processor is outside the installed PA source')
        # Bind all installed processor/helper Python sources. The operator allows
        # the deterministic bundle digest, not an arbitrary user-provided script.
        paths = sorted({selected, *root.glob('*.py'), *root.joinpath('process').rglob('*.py')})
        execution_request.properties['access']['code'] = {
            path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
        code = execution_request.properties['access']['code']
        bundle = hashlib.sha256(json.dumps(code, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        execution_request.properties['access']['processor_code'] = {'resourceId': execution_request.properties['access']['process'], 'sha256': bundle}
        for target in execution_request.properties['access'].get('private_targets', []):
            if target['processorId'] != execution_request.properties['access']['process'] or target['sha256'] != bundle:
                raise PermissionError('Configured processor bytes differ from installed source')

    def prepare_sources(self, request, binding):
        """Use the existing generated readers to bind export inputs before queueing.

        Computational processes can resolve dynamic inputs at run time. Those reads
        are captured by the same client and required on the completed result.
        """
        import openapi_client as dm
        inputs = request.model_dump(by_alias=True, exclude_none=True).get('inputs', {})
        inputs = {name: value.get('value', value) if isinstance(value, dict) else value
                  for name, value in inputs.items()}
        client = make_client(binding)
        private = binding['mode'] == 'private'
        indicators = dm.IndicatorsApi(client) if private else dm.IndicatorsPublicApi(client)
        georesources = dm.GeoresourcesApi(client) if private else dm.GeoresourcesPublicApi(client)
        for name in ('single_export', 'multiple_export', 'spatial_unit'):
            config = inputs.get(name)
            if not isinstance(config, dict):
                continue
            for indicator in config.get('indicators', []):
                identifier = indicator['indicator_id']
                (indicators.get_indicator_by_id if private else indicators.get_public_indicator_by_id)(identifier)
                for spatial_unit in indicator.get('spatial_unit_ids', [config.get('spatial_unit_id')]):
                    if spatial_unit:
                        (indicators.get_indicator_by_spatial_unit_id_and_id_without_preload_content if private
                         else indicators.get_public_indicator_by_spatial_unit_id_and_id_without_preload_content)(identifier, spatial_unit)
            for resource in config.get('georessources', []):
                identifier = resource['georessource_id']
                (georesources.get_georesource_by_id if private else georesources.get_public_georesource_by_id)(identifier)
                (georesources.get_all_georesource_features_by_id_without_preload_content if private
                 else georesources.get_all_public_georesource_features_by_id_without_preload_content)(identifier)
        # Preflight visibility is not a list of historical used contributions.
        # At status/trigger time require these sources to remain readable, while
        # the completed run's manifest contains its precise selected IDs/dates.
        return [{'path': item['path'], 'digest': item['digest'], 'contributions': []} for item in client.reads]

    def authorize(self, parameters, identifier, state=None, schedule=False):
        error = ScheduleNotFoundError if schedule else JobNotFoundError
        try:
            from pygeoapi_prefect.schemas import ExecuteRequest
            request = ExecuteRequest.model_validate(parameters['execution_request'])
            binding = validate_binding(request)
            if binding['mode'] == 'private':
                if not has_request_context() or not g.get('verified_identity') or g.get('user_id') != binding['owner']:
                    raise error()
            # Planned sources establish present visibility for a future run;
            # only an actual read manifest binds a historical artifact revision.
            self.revalidate({'reads': binding.get('planned_reads', [])}, binding, artifact=False)
            if schedule:
                # Renew and check current source visibility before any manual trigger.
                self.check_planned_sources(request, binding)
                return binding
            manifest_path = job_directory(identifier) / '.access.json'
            if manifest_path.is_symlink():
                raise error()
            if manifest_path.exists():
                manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
                if manifest.get('version') != 1 or manifest.get('job') != identifier or manifest.get('binding') != binding:
                    raise error()
                self.revalidate(manifest, binding)
            elif getattr(state, 'value', state) not in {'SCHEDULED', 'PENDING', 'RUNNING', 'PAUSED'}:
                raise error()
            return binding
        except (JobNotFoundError, ScheduleNotFoundError):
            raise
        except Exception:
            raise error() from None

    def check_planned_sources(self, request, binding):
        # Actual contributions are validated once a run has read them. A scheduled
        # request must still renew its original person, never substitute a service user.
        if binding['mode'] == 'private':
            private_token(binding)

    def revalidate(self, manifest, binding, *, artifact=True):
        client = make_client(binding)
        for source in manifest['reads']:
            path = source['path']
            if not path.startswith('/') or path.startswith('//') or urlsplit(path).scheme or '\\' in path or '..' in Path(urlsplit(path).path).parts:
                raise PermissionError('Invalid provenance provider')
            # DM metadata needs explicit JSON. Some feature reads negotiate as octet streams.
            headers = {'Accept': 'application/json, application/octet-stream'}
            if binding['mode'] == 'private':
                headers['Authorization'] = 'Bearer ' + client.configuration.access_token
            response = client.call_api('GET', client.configuration.host.rstrip('/') + path, header_params=headers)
            document = json.loads(response.data)
            current = readable_contributions(document)
            if not artifact:
                continue
            original = source.get('r7', {}).get('source')
            headers = response.getheaders()
            original_private = original and any(original.get(field) is not None for field in SOURCE_BINDING_FIELDS[1:])
            if original_private or has_private_source_headers(headers) or (original and original.get('sourceJoinId')):
                # A current readable revision cannot stand in for the revision
                # actually consumed by an archived artifact. Numeric values and
                # additional contributions deliberately remain outside this binding.
                actual = private_results.capture(path, document, headers)['source']
                if original_private or has_private_source_headers(headers):
                    if not original or any(not original.get(field) for field in SOURCE_BINDING_FIELDS):
                        raise PermissionError('Missing original private source provenance')
                if not original or any(actual.get(field) != original.get(field) for field in SOURCE_BINDING_FIELDS):
                    raise PermissionError('Used source join/revision is no longer readable')
            if not still_readable(source['contributions'], current):
                raise PermissionError('A required source contribution is no longer readable')

    def file(self, job_id, filename):
        manifest = json.loads((job_directory(job_id) / '.access.json').read_text(encoding='utf-8'))
        if filename not in manifest['files']:
            raise JobNotFoundError()
        path = bound_file(job_id, filename)
        if hashlib.sha256(path.read_bytes()).hexdigest() != manifest['files'][filename]['sha256']:
            raise JobNotFoundError()
        return path, manifest['files'][filename]['mime']

    def result_directory(self, job_id):
        return job_directory(job_id)

    def authorize_deletion(self, job_id, properties):
        binding = properties.get('access', {})
        if binding.get('mode') != 'private' or not has_request_context() or not g.get('verified_identity') or g.get('user_id') != binding.get('owner'):
            raise JobNotFoundError()
