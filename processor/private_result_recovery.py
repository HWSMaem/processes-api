"""Private stdin entry for the operator's fresh PA recovery calculation.

The matching DM Finalize owns durable ticket, pending revision, fence and write
authority. This adapter returns one fresh in-memory preparation only.
"""
from importlib import import_module
from inspect import getfile
import json
import os
from pathlib import Path
import re
import sys
import time


MAX_INPUT_BYTES = 1024 * 1024
BEARER = re.compile(r'Bearer [^\s]+')


def installed_processor(process_id, policy, execution):
    from .access import validate_binding
    from .process.base import KommonitorProcess
    from .process_registry import processor_sources

    directory = Path(__file__).resolve().parent / 'process'
    matches = [source for package in ('kommonitor', 'custom')
               for source, name in processor_sources(directory, package) if name == process_id]
    if len(matches) != 1 or matches[0].is_symlink():
        raise PermissionError('A single registered processor source is required')
    source = matches[0]
    policy.bind_processor_source(source, execution)
    validate_binding(execution, verify_code=True)
    module = import_module(f'.process.{source.parent.name}.{source.stem}', __package__)
    processor = getattr(module, process_id, None)
    if (not isinstance(processor, type) or not issubclass(processor, KommonitorProcess)
            or Path(getfile(processor)).resolve() != source):
        raise PermissionError('Installed calculation processor required')
    return processor


def require_targets(execution, target):
    from .process.base import format_inputs

    inputs = format_inputs.fn(execution)
    times = inputs.get('target_time')
    if (inputs.get('target_indicator_id') != target.indicator_id
            or inputs.get('target_spatial_units') != [target.spatial_unit_id]
            or not isinstance(times, dict) or times.get('mode') != 'DATES'
            or times.get('excludeDates', []) != [] or not isinstance(times.get('includeDates'), list)
            or tuple(sorted(times['includeDates'])) != target.target_times):
        raise PermissionError('Recovery inputs differ from the prepared target and dates')


def prepare(invocation):
    from flask import Flask, g
    from pygeoapi_prefect.schemas import ExecuteRequest

    from .access import ProcessingAccessPolicy, reject_credentials
    from .auth import KomMonitorIntrospectTokenValidator
    from .private_results import RecoveryTarget
    from .process.base import KommonitorProcess

    if not isinstance(invocation, dict) or set(invocation) != {'target', 'input', 'actorAuthorization'}:
        raise PermissionError('Invalid private recovery request')
    target = RecoveryTarget.parse(invocation['target'])
    authorization = invocation['actorAuthorization']
    arguments = invocation['input']
    if (not isinstance(authorization, str) or len(authorization) > 16377 or not BEARER.fullmatch(authorization)
            or not isinstance(arguments, dict) or set(arguments) != {'processId', 'inputs'}
            or not isinstance(arguments['processId'], str) or not arguments['processId'].isidentifier()
            or not isinstance(arguments['inputs'], dict)):
        raise PermissionError('Invalid private recovery request')
    reject_credentials(arguments['inputs'])
    execution = ExecuteRequest.model_validate({'inputs': arguments['inputs']})
    require_targets(execution, target)
    process_id = arguments['processId']

    # Existing auth and personal DM adapters share Flask's request-scoped
    # context. Create only that local context, without routing or dispatch, and
    # populate it exclusively through the existing OAuth validator.
    with Flask(__name__).test_request_context(headers={'Authorization': authorization}):
        validator = KomMonitorIntrospectTokenValidator()
        token = validator.introspect_token(authorization, allow_redirects=False)
        validator.validate_token(token, [], None)
        name = g.user
        if (g.user_id != target.actor_subject or not g.identity_expires > time.time()
                or not isinstance(name, str) or not name or name.startswith('service-account-')
                or token.get('grant_type') == 'client_credentials'):
            raise PermissionError('Prepared personal recovery identity required')
        policy = ProcessingAccessPolicy()
        policy.bind(process_id, execution)
        allowed = execution.properties['access']['private_targets']
        if not any(item['spatialUnitId'] == target.spatial_unit_id and item['processorId'] == process_id
                   for item in allowed):
            raise PermissionError('No installed processor binding for the prepared target')
        processor = installed_processor(process_id, policy, execution)
        wire, producer = KommonitorProcess.prepare_process_handoff(
            processor.run, target.ticket_id, execution, spatial_unit_id=target.spatial_unit_id,
            target_times=target.target_times, recovery=target,
        )
        return {'body': wire.to_dict(), 'producerAuthorization': producer}


def unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError('Duplicate field in private recovery request')
    return result


def main():
    # Some shared processors print feature details. Keep the original output
    # pipe for the protocol and discard Python and native output from this child.
    with os.fdopen(os.dup(1), 'w', encoding='utf-8') as response, open(os.devnull, 'w') as quiet:
        os.dup2(quiet.fileno(), 1)
        os.dup2(quiet.fileno(), 2)
        try:
            raw = sys.stdin.buffer.read(MAX_INPUT_BYTES + 1)
            if len(raw) > MAX_INPUT_BYTES:
                raise ValueError('Private recovery input is too large')
            invocation = json.loads(raw.decode('utf-8'), object_pairs_hook=unique_fields)
            output = json.dumps(prepare(invocation), allow_nan=False, separators=(',', ':'))
        except Exception:
            print('{"status":"recovery_failed"}', file=response)
            return 1
        print(output, file=response)
        return 0


if __name__ == '__main__':
    raise SystemExit(main())
