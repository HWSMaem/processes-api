"""Trusted PA persister boundary. No producer credential enters a processor/client read.

Only operator-bound installed processors and concrete target joins may materialize
private results. DM remains the authority for source and target rights.
"""
import copy
import datetime as dt
import hashlib
import json
import math
import os
import re
import stat
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlsplit, parse_qs, quote

import requests
import rfc8785
from pydantic import PrivateAttr
from openapi_client.models.indicator_put_input_type import IndicatorPUTInputType

HEX = re.compile(r'^[0-9a-f]{64}$')


class IndicatorPutWire(IndicatorPUTInputType):
    """Retain the complete SSOT wire through the generated API's typed boundary.

    PythonClientCodegen 7.14.0 flattens the abstract valueMapping base to timestamp
    alone. Its dictionary conversion therefore drops indicatorValue (and NoData).
    Validate the generated envelope, but serialize the original JSON object. This
    adapter changes neither generated sources nor the published wire contract.
    """
    _wire: dict = PrivateAttr()

    @classmethod
    def from_wire(cls, body):
        result = cls.from_dict(body)
        result._wire = copy.deepcopy(body)
        # Reject non-JSON values and invalid RFC8785 strings/numbers before HTTP.
        output_digest('', '', body)
        return result

    def to_dict(self):
        return copy.deepcopy(self._wire)


def fully_public_reads(client):
    """A private execution cannot declassify an unmarked private contribution."""
    if client.capture_invalid:
        return False
    captured = [read.get('r7') for read in client.reads]
    if any(not item for item in captured):
        return False
    metadata = [item for item in captured if item['kind'] == 'metadata']
    for read, item in zip(client.reads, captured):
        if read['path'].startswith('/public/'):
            continue
        if item['kind'] == 'metadata':
            if item['document'].get('isPublic') is not True:
                return False
        elif item['kind'] == 'values':
            source = item['source']
            if source.get('privateResultRevision'):
                return False
            policy = next((m['document'] for m in metadata if
                           (m['resourceType'], m['resourceId']) ==
                           (source['resourceType'], source['resourceId'])), None)
            if policy is None:
                return False
            if source['resourceType'] == 'INDICATOR':
                policy = next((j for j in policy.get('applicableSpatialUnits', [])
                               if j['spatialUnitId'] == source['spatialUnitId']), policy)
            if policy.get('isPublic') is not True:
                return False
        else:
            return False
    return True


def output_digest(indicator, spatial, body):
    wire = {key: value for key, value in body.items() if key != 'privateResult'}
    envelope = {'indicatorId': indicator, 'targetSpatialUnitId': spatial, 'indicatorData': wire}
    # JSON numbers use the RFC's IEEE754 domain, as in the DM/ECMAScript
    # consumers. The library owns number formatting, escaping and UTF16 sorting.
    parsed = json.loads(json.dumps(envelope, allow_nan=False), parse_int=float, parse_float=float)
    return hashlib.sha256(rfc8785.dumps(parsed)).hexdigest()


def producer_authorization():
    """Use the existing OAuth introspection transport, never a local JWT parser."""
    try:
        try:
            from . import auth
        except ImportError:
            import auth
        client = os.environ['PRIVATE_RESULT_PRODUCER_CLIENT_ID']
        subject = os.environ['PRIVATE_RESULT_PRODUCER_SUBJECT']
        audience = os.environ['PRIVATE_RESULT_PRODUCER_AUDIENCE']
        issuer = os.environ['PRIVATE_RESULT_PRODUCER_ISSUER']
        secret_path = Path(os.environ['PRIVATE_RESULT_PRODUCER_SECRET_FILE'])
        transport = auth.KC_URL
        realm = auth.KC_REALM_NAME
        for address in (issuer, transport):
            url = urlsplit(address)
            if url.scheme not in ('http', 'https') or not url.hostname or url.username or url.password or url.query or url.fragment or any(c.isspace() for c in address):
                raise ValueError()
        if client != 'kommonitor-private-result-pa' or not subject or not audience or not realm or re.search(r'[\s/\\?#]', realm) or realm in ('.', '..') or not issuer.endswith('/realms/' + quote(realm, safe='')):
            raise ValueError()
        info = secret_path.lstat()
        if not secret_path.is_absolute() or not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= 4096 or (os.name != 'nt' and info.st_mode & 0o077):
            raise ValueError()
        secret = secret_path.read_text(encoding='utf-8').strip()
        if not secret:
            raise ValueError()
        endpoint = transport.rstrip('/') + '/realms/' + quote(realm, safe='') + '/protocol/openid-connect/token'
        response = requests.post(endpoint, data={'grant_type': 'client_credentials',
                         'client_id': client, 'client_secret': secret}, timeout=5, allow_redirects=False)
        if response.status_code != 200:
            raise ValueError()
        result = response.json()
        token = result['access_token']
        if not isinstance(token, str) or not token or any(c.isspace() for c in token) or len(token) > 16370 or result.get('token_type', '').lower() != 'bearer' or type(result.get('expires_in')) not in (int, float) or not 0 < result['expires_in'] <= 120:
            raise ValueError()
        response = requests.post(endpoint + '/introspect', data={'token': token,
                    'token_type_hint': 'access_token'}, auth=(client, secret), timeout=5, allow_redirects=False)
        if response.status_code != 200:
            raise ValueError()
        claims = response.json()
        now = time.time()
        if claims.get('active') is not True or claims.get('sub') != subject or claims.get('iss') != issuer or claims.get('azp', claims.get('client_id')) != client or (claims.get('azp') and claims.get('client_id') and claims['azp'] != claims['client_id']):
            raise ValueError()
        if type(claims.get('exp')) not in (int, float) or not now < claims['exp'] <= now + 120 or ('nbf' in claims and (type(claims['nbf']) not in (int, float) or claims['nbf'] > now)):
            raise ValueError()
        audiences = claims.get('aud')
        if audience not in (audiences if isinstance(audiences, list) else [audiences]) or 'private-result-producer' not in claims.get('resource_access', {}).get(audience, {}).get('roles', []):
            raise ValueError()
        # The producer has no Fachrechte. Neither groups nor realm capabilities
        # may turn this credential into an execution identity.
        if claims.get('groups') or claims.get('realm_access', {}).get('roles'):
            raise ValueError()
        for name, access in claims.get('resource_access', {}).items():
            if set(access.get('roles', [])) - ({'private-result-producer'} if name == audience else set()):
                raise ValueError()
        return 'Bearer ' + token
    except Exception:
        raise PermissionError('Private result producer unavailable') from None


def bind_targets(binding, inputs):
    try:
        targets = json.loads(os.getenv('PA_PRIVATE_RESULT_TARGETS', '[]'))
        if not isinstance(targets, list):
            raise ValueError()
        seen = set()
        for target in targets:
            if set(target) != {'indicatorId', 'spatialUnitId', 'processorId', 'sha256'} or any(not isinstance(target[k], str) or not 0 < len(target[k]) <= 255 for k in ('indicatorId', 'spatialUnitId', 'processorId')) or not HEX.fullmatch(target['sha256']):
                raise ValueError()
            key = (target['indicatorId'], target['spatialUnitId'])
            if key in seen:
                raise ValueError()
            seen.add(key)
        target_id = inputs.get('target_indicator_id')
        if isinstance(target_id, dict):
            target_id = target_id.get('value')
        binding['private_targets'] = copy.deepcopy([t for t in targets if t['indicatorId'] == target_id])
    except Exception:
        raise PermissionError('Private target configuration unavailable') from None


def capture(path, document, headers):
    """Normalize only existing DM routes. Unknown dynamic/regional data stays invalid."""
    url = urlsplit(path)
    parts = [unquote(p) for p in url.path.strip('/').split('/')]
    if parts and parts[0] == 'public':
        parts = parts[1:]
    if not parts or parts[0] not in ('indicators', 'spatial-units', 'georesources'):
        raise ValueError('Uncaptured DM route')
    if any(not p or p in ('.', '..') or '/' in p or '\\' in p for p in parts):
        raise ValueError('Invalid DM identifier')
    resource = {'indicators':'INDICATOR', 'spatial-units':'SPATIAL_UNIT', 'georesources':'GEORESOURCE'}[parts[0]]
    if len(parts) == 1:
        return {'kind': 'catalogue', 'resourceType': resource, 'document': copy.deepcopy(document)}
    identifier = parts[1]
    if len(parts) == 2:
        return {'kind': 'metadata', 'resourceType': resource, 'resourceId': identifier, 'document': copy.deepcopy(document)}
    spatial = parts[2] if resource == 'INDICATOR' else identifier if resource == 'SPATIAL_UNIT' else None
    tail = parts[3:] if resource == 'INDICATOR' else parts[2:]
    selector = 'FEATURE_COLLECTION'
    params = {}
    date = None
    without_geometry = bool(tail and tail[-1] == 'without-geometry')
    if without_geometry:
        selector = 'VALUES_WITHOUT_GEOMETRY'
        tail = tail[:-1]
    if tail and tail[0] == 'singleFeature':
        if len(tail) not in (2,4) or (len(tail)==4 and tail[2]!='singleFeatureRecord'):
            raise ValueError('Unknown selector')
        selector='SINGLE_FEATURE';params['featureId']=tail[1]
        if len(tail)==4:
            selector='SINGLE_FEATURE_RECORD';params['featureRecordId']=tail[3]
    elif tail and all(p.isdigit() for p in tail):
        if len(tail)!=3:
            raise ValueError('Incomplete date cannot be privately persisted')
        value=dt.date(*map(int,tail));date={'year':value.year,'month':value.month,'day':value.day}
    elif tail not in ([],['allFeatures']):
        raise ValueError('Uncaptured regional route')
    query=parse_qs(url.query,keep_blank_values=True)
    if set(query)-{'simplifyGeometries'} or any(len(v)!=1 for v in query.values()) or (without_geometry and query):
        raise ValueError('Uncaptured query')
    if not without_geometry:
        params['simplifyGeometries']=query.get('simplifyGeometries',['original'])[0]
        if params['simplifyGeometries'] not in ('original','weak','medium','strong'):
            raise ValueError('Invalid simplification')
    h={k.lower():v for k,v in headers.items()}
    if resource=='INDICATOR':
        join=h.get('x-kommonitor-indicator-join-id')
        if not join or not spatial:
            raise ValueError('Concrete source join is missing')
    else:
        join=None
    generation=h.get('x-kommonitor-private-result-generation');revision=h.get('x-kommonitor-private-result-revision')
    if (generation is None)!=(revision is None):
        raise ValueError('Incomplete private source revision')
    if generation is not None:
        if resource != 'INDICATOR':
            raise ValueError('Only indicators carry private revisions')
        if not re.fullmatch(r'[1-9][0-9]*',str(generation)) or str(uuid.UUID(revision))!=revision:
            raise ValueError('Invalid private source revision')
        generation=int(generation)
    rows=([document] if document.get('type')=='Feature' else document.get('features')) if isinstance(document,dict) else document
    if not isinstance(rows,list):
        raise ValueError('Regional values are not metadata inputs')
    used=[]
    for row in rows:
        if not isinstance(row,dict):
            raise ValueError('Invalid record')
        props=row.get('properties',row);fid=props.get('ID',props.get('spatialReferenceKey'))
        if fid is None or not str(fid):
            raise ValueError('Missing business identifier')
        record=row.get('id',props.get('fid'));record=None if record is None else str(record).rsplit('.',1)[-1]
        times=sorted({key[5:] for key in props if key.startswith('DATE_')} | {v['timestamp'] for v in props.get('valueMapping',[])})
        for timestamp in times:dt.date.fromisoformat(timestamp)
        lifespan={name:props.get(name) for name in ('validStartDate','validEndDate')}
        for value in lifespan.values():
            if value is not None:dt.date.fromisoformat(value)
        used.append(dict(featureId=str(fid),recordId=record,**lifespan,geometryDate=dt.date(**date).isoformat() if date else None,valueTimes=times))
    return {'kind':'values','source':dict(resourceType=resource,resourceId=identifier,sourceJoinId=join,spatialUnitId=spatial,readMode='DATED' if date else 'UNDATED',date=date,selector={'type':selector,'parameters':params},usedRecords=used,privateResultGeneration=generation,privateResultRevision=revision)}


@dataclass(frozen=True)
class RecoveryTarget:
    """The target received directly from the operator's internal DM Prepare."""
    ticket_id: str
    indicator_id: str
    spatial_unit_id: str
    spatial_unit_name: str
    generation: int
    pending_revision: str
    target_times: tuple[str, ...]
    actor_subject: str
    owner_id: str
    permissions: tuple[str, ...]

    @classmethod
    def parse(cls, value):
        text_fields = ('indicatorId', 'spatialUnitId', 'spatialUnitName', 'actorSubject', 'ownerId')
        fields = {*text_fields, 'ticketId', 'pendingRevision', 'generation', 'targetTimes', 'permissions'}

        def text(item):
            return isinstance(item, str) and bool(item.strip()) and len(item) <= 255

        try:
            if not isinstance(value, dict) or set(value) != fields:
                raise ValueError()
            if not all(text(value[key]) for key in text_fields):
                raise ValueError()
            for key in ('ticketId', 'pendingRevision'):
                if not text(value[key]) or str(uuid.UUID(value[key])) != value[key]:
                    raise ValueError()
            generation = value['generation']
            times = value['targetTimes']
            permissions = value['permissions']
            if (type(generation) is not int or not 1 <= generation <= 2**53 - 1
                    or not isinstance(times, list) or not 0 < len(times) <= 256
                    or len(set(times)) != len(times) or any(dt.date.fromisoformat(time).isoformat() != time
                                                          for time in times)
                    or not isinstance(permissions, list) or not all(text(item) for item in permissions)):
                raise ValueError()
        except (TypeError, ValueError):
            raise PermissionError('Invalid private recovery target') from None
        return cls(value['ticketId'], value['indicatorId'], value['spatialUnitId'], value['spatialUnitName'],
                   generation, value['pendingRevision'], tuple(sorted(times)), value['actorSubject'],
                   value['ownerId'], tuple(permissions))

    def require_current(self, actor, indicator, spatial, join, unit):
        if (actor != self.actor_subject or indicator != self.indicator_id or spatial != self.spatial_unit_id
                or join is None or join.get('privateResultState') not in ('BLOCKED', 'FAILED')
                or type(join.get('privateResultGeneration')) is not int
                or join['privateResultGeneration'] != self.generation or join.get('isPublic') is not False
                or join.get('ownerId') != self.owner_id or join.get('permissions') != list(self.permissions)
                or join.get('spatialUnitName') != self.spatial_unit_name
                or unit.get('spatialUnitLevel') != self.spatial_unit_name):
            raise PermissionError('Closed target no longer matches the prepared recovery')


class PrivatePersister:
    def __init__(self,binding,client,job):
        self.binding=binding;self.client=client;self.job=job;self.generations={}

    def prepare_handoff(self,indicator,results,spatial,target_times,*,recovery=None):
        """One complete typed PUT, retaining the normal target/source policy.

        target_times is an exact completeness constraint, never authority to
        overwrite a closed join or choose a different expected generation.
        The existing materializer alone owns provenance and Producer acquisition.
        """
        if not isinstance(target_times,(list,tuple)) or not 0 < len(target_times) <= 256:
            raise PermissionError('Complete target times required')
        try:
            expected=sorted(target_times)
            if len(set(expected))!=len(expected) or any(dt.date.fromisoformat(t).isoformat()!=t for t in expected):
                raise ValueError()
            if len(results)!=1 or results[0].get('spatial_unit_id')!=spatial:
                raise ValueError()
            rows=results[0].get('indicatorValues')
            if not rows or any(sorted(v['timestamp'] for v in row['valueMapping'])!=expected for row in rows):
                raise ValueError()
        except (TypeError,ValueError,KeyError,AttributeError):
            raise PermissionError('Complete single-target calculation required') from None
        prepared=self.prepare(indicator,results[0],recovery=recovery)
        if prepared is None:
            raise PermissionError('Private target preparation required')
        body,producer=prepared
        return IndicatorPutWire.from_wire(body),producer

    def prepare(self,indicator,res,*,recovery=None):
        # res contains an internal level hint; it is never part of the PUT wire.
        spatial=res.get('spatial_unit_id')
        targets=self.binding.get('private_targets',[])
        private=bool(targets) or res.get('isPublic') is not True or any(r.get('r7',{}).get('source',{}).get('privateResultRevision') for r in self.client.reads)
        if not private:
            if not fully_public_reads(self.client):
                raise PermissionError('Public persistence requires fully public inputs')
            return None
        if self.binding.get('mode')!='private' or self.binding.get('kind')!='personal' or not self.binding.get('owner') or not spatial or self.client.capture_invalid:
            raise PermissionError('Private execution/source binding unavailable')
        target=next((t for t in targets if t['indicatorId']==indicator and t['spatialUnitId']==spatial),None)
        code=self.binding.get('processor_code')
        if target is None or not code or target['processorId']!=code['resourceId'] or target['sha256']!=code['sha256']:
            raise PermissionError('Private target/code binding unavailable')
        # Fetch target policy separately with the execution credential. This is
        # neither input provenance nor producer credential transport.
        with self.client.policy_read():
            import openapi_client as dm
            # Generated to_dict() intentionally removes readOnly properties.
            # This is a policy response, so retain its generation/state fields.
            meta=dm.IndicatorsApi(self.client).get_indicator_by_id(indicator).model_dump(mode='json',by_alias=True,exclude_none=True)
            unit=dm.SpatialUnitsApi(self.client).get_spatial_units_by_id(spatial).to_dict()
        joins=[j for j in meta.get('applicableSpatialUnits',[]) if j['spatialUnitId']==spatial]
        if len(joins)>1:
            raise PermissionError('Ambiguous private target')
        join=joins[0] if joins else None
        if recovery is not None:
            if not isinstance(recovery, RecoveryTarget):
                raise PermissionError('Operator recovery context required')
            recovery.require_current(self.binding['owner'],indicator,spatial,join,unit)
        elif join and (join.get('privateResultState')!='ACTIVE' or type(join.get('privateResultGeneration')) is not int or join['privateResultGeneration']<1):
            raise PermissionError('Existing legacy or closed target cannot be repurposed')
        policy=join or meta
        if policy.get('isPublic') is not False or not policy.get('ownerId') or not isinstance(policy.get('permissions'),list) or unit.get('spatialUnitLevel')!=res.get('applicableSpatialUnit'):
            raise PermissionError('Private target policy unavailable')
        for k in ('ownerId','permissions','isPublic'):
            if res.get(k)!=policy[k]:
                raise PermissionError('Processor target policy differs from authorized policy')
        body=copy.deepcopy({k:v for k,v in res.items() if k!='spatial_unit_id'})
        if 'privateResult' in body:
            raise PermissionError('Caller provenance is forbidden')
        times=sorted({v['timestamp'] for row in body.get('indicatorValues',[]) for v in row.get('valueMapping',[])})
        if not times or len(times)>256:raise PermissionError('Private output times unavailable')
        for value in times:dt.date.fromisoformat(value)
        sources=[];metadata=[]
        for observation in self.client.reads:
            captured=observation.get('r7')
            if not captured:raise PermissionError('Uncaptured source')
            if captured['kind']=='values':sources.append(copy.deepcopy(captured['source']))
            elif captured['kind']=='metadata':metadata.append(captured)
            else:raise PermissionError('Unbound catalogue or unknown source')
        if not sources:raise PermissionError('Missing captured source reads')
        for item in metadata:
            if item['document'].get('regionalReferenceValues'):
                raise PermissionError('Unbound regional metadata values cannot be privately persisted')
            if item['resourceType']=='INDICATOR':
                if item['resourceId']==indicator:continue
                concrete=[s for s in sources if s['resourceType']=='INDICATOR' and s['resourceId']==item['resourceId']]
                if not concrete:raise PermissionError('Unbound regional metadata cannot be a RESOURCE input')
                # Its ordinary metadata was used to choose time/units. Conservatively
                # bind it to each real concrete join read, never an invented join.
                for value in concrete:
                    source=copy.deepcopy(value);source.update(readMode='UNDATED',date=None,selector={'type':'RESOURCE','parameters':{}},usedRecords=[]);sources.append(source)
            elif not any(s['resourceType']==item['resourceType'] and s['resourceId']==item['resourceId'] for s in sources):
                source=dict(resourceType=item['resourceType'],resourceId=item['resourceId'],sourceJoinId=None,spatialUnitId=item['resourceId'] if item['resourceType']=='SPATIAL_UNIT' else None,readMode='UNDATED',date=None,selector={'type':'RESOURCE','parameters':{}},usedRecords=[],privateResultGeneration=None,privateResultRevision=None)
                sources.append(source)
        for source in sources:
            if source['resourceType']=='GEORESOURCE':
                meta=next((m['document'] for m in metadata if m['resourceType']=='GEORESOURCE' and m['resourceId']==source['resourceId']),None)
                if meta is None or 'spatialUnitId' not in meta:
                    raise PermissionError('Actual georesource level binding unavailable')
                source['spatialUnitId']=meta['spatialUnitId']
        if recovery is None:
            generation=self.generations.get(spatial,join['privateResultGeneration'] if join else 0)
            write_id=str(uuid.uuid4())
        else:
            if tuple(times) != recovery.target_times or self.job != recovery.ticket_id:
                raise PermissionError('Recovery output does not cover the prepared ticket')
            generation=recovery.generation
            write_id=recovery.ticket_id
        extension=dict(version=1,policy='PRIVATE_SOURCE_BOUND',executionId=self.job,executionType='PERSONAL',actorSubject=self.binding['owner'],producerId='kommonitor-private-result-pa',targetSpatialUnitId=spatial,expectedGeneration=generation,writeId=write_id,outputDigest=output_digest(indicator,spatial,body),codeBindings=[copy.deepcopy(code)],targetTimes=[{'timestamp':t,'sources':copy.deepcopy(sources)} for t in times])
        if len(sources)*len(times)>256 or sum(len(s['usedRecords']) for s in sources)*len(times)>100000 or len(rfc8785.dumps(extension))>8388608:raise PermissionError('Private result limits exceeded')
        body['privateResult']=extension
        return body,producer_authorization()

    def confirm(self,indicator,body,response):
        # The current DM PUT returns 200/Location only. Confirm the committed
        # generation through its existing authorized, stored join metadata.
        # Origin headers belong to concrete value reads, not to this PUT.
        import openapi_client as dm
        ext=body['privateResult']
        if response.status_code!=200:
            raise PermissionError('Private result generation was not confirmed')
        with self.client.policy_read():
            meta=dm.IndicatorsApi(self.client).get_indicator_by_id(indicator).model_dump(mode='json',by_alias=True,exclude_none=True)
        joins=[join for join in meta.get('applicableSpatialUnits',[]) if join['spatialUnitId']==ext['targetSpatialUnitId']]
        if len(joins)!=1:
            raise PermissionError('Private result generation was not confirmed')
        join=joins[0]
        if join.get('privateResultState')!='ACTIVE' or type(join.get('privateResultGeneration')) is not int or join['privateResultGeneration']!=ext['expectedGeneration']+1 or any(join.get(key)!=body[key] for key in ('ownerId','isPublic','permissions')):
            raise PermissionError('Private result generation was not confirmed')
        self.generations[ext['targetSpatialUnitId']]=ext['expectedGeneration']+1
