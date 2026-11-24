import os
import time

import requests
from authlib.oauth2.rfc6750 import InvalidTokenError
from authlib.oauth2.rfc7662 import IntrospectTokenValidator, IntrospectionToken
from flask import g, request as flask_request
from oauthlib.oauth2 import OAuth2Token

KC_URL = os.getenv('KC_URL', "https://keycloak:8443")
KC_CLIENT_ID = os.getenv('KC_CLIENT_ID', "kommonitor-processor")
KC_CLIENT_SECRET = os.getenv('KC_CLIENT_SECRET', "processor-secret")
KC_REALM_NAME = os.getenv('KC_REALM_NAME', "kommonitor-demo")
ALLOWED_ROLES = tuple(os.getenv('ALLOWED_ROLES', "kommonitor-creator").split(","))

PUBLIC_PROCESSES = ["MultipleExport", "SingleExport", "SpatialUnitExport"]

API_GET_PROCESSES = "get_processes"
API_CREATE_PROCESS = "create_process"
API_UPDATE_PROCESS = "update_process"
API_EXECUTE_PROCESS = "execute_process_jobs"
API_SCHEDULE_PROCESS = "schedule_process"
API_GET_SCHEDULES = "get_schedules"
API_SCHEDULE_EXECUTION = "schedule_execution"
API_GET_JOBS = "get_jobs"
API_GET_JOB_RESULT = "get_job_result"
API_GET_JOB_RESULT_RESOURCE = "get_job_result_resource"
API_SEND_REPORT = "send_report"
API_DOWNLOAD_FILE = "download_file"


def check_process_authentication_required(process_id):
    if process_id in PUBLIC_PROCESSES:
        return False
    else:
        return True


def check_endpoint_authentication_required(endpoint, view_args):
    if endpoint in (API_DOWNLOAD_FILE, API_GET_JOB_RESULT, API_GET_JOB_RESULT_RESOURCE, API_GET_JOBS):
        return False
    elif endpoint == API_EXECUTE_PROCESS:
        process_id = view_args.get('process_id')
        return check_process_authentication_required(process_id)
    else:
        return True


class KomMonitorIntrospectTokenValidator(IntrospectTokenValidator):
    def introspect_token(self, token_string, *, allow_redirects=None):
        g.verified_identity = False
        g.identity_expires = None
        g.user_id = None
        g.bearer = None
        url = f"{KC_URL}/realms/{KC_REALM_NAME}/protocol/openid-connect/token/introspect"
        data = {'token': token_string[7:], 'token_type_hint': 'access_token'}\
            if token_string.startswith('Bearer')\
            else {'token': token_string, 'token_type_hint': 'access_token'}
        auth = (KC_CLIENT_ID, KC_CLIENT_SECRET)
        options = {} if allow_redirects is None else {'allow_redirects': allow_redirects}
        resp = requests.post(url, data=data, auth=auth, timeout=20, **options)
        resp.raise_for_status()
        if allow_redirects is False and resp.status_code != 200:
            raise InvalidTokenError()
        token = resp.json()
        # Store username and roles in context
        if token.get('active') is True:
            g.user = token.get('username', token.get('preferred_username'))
            g.user_id = token.get('sub')
            g.roles = token.get('realm_access', {}).get('roles', [])
            g.token = resp.content
        else:
            g.user = None
            g.roles = None

        return token

    def validate_token(self, token, scopes, request):
        endpoint = flask_request.endpoint
        view_args = flask_request.view_args or {}

        requires_auth = check_endpoint_authentication_required(endpoint, view_args)

        if token is None:
            if requires_auth:
                raise InvalidTokenError()
            return

        if not token or token.get("active") is not True or not isinstance(token.get('exp'), (int, float)) or token['exp'] <= time.time() or not token.get('sub'):
            raise InvalidTokenError()

        if not any(role.endswith(ALLOWED_ROLES) for role in token.get("realm_access", {}).get("roles", [])):
            raise InvalidTokenError()
        g.user_id = token['sub']
        g.roles = token.get('realm_access', {}).get('roles', [])
        g.identity_claims = {'realm_roles': sorted(g.roles),
                             'resource_roles': {name: sorted(value.get('roles', []))
                                                for name, value in token.get('resource_access', {}).items()},
                             'groups': sorted(token.get('groups', []))}
        g.verified_identity = True
        g.identity_expires = token['exp']
        authorization = flask_request.headers.get('Authorization', '')
        g.bearer = authorization[7:] if authorization.startswith('Bearer ') else None
