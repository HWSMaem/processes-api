"""Real generated HTTP client, access boundary and flow; only external transports adapted."""
import copy,json,logging,math,os,socket,tempfile,time,unittest,uuid
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch,Mock
from contextlib import ExitStack
from urllib.parse import urlsplit
from flask import Flask,g
import openapi_client as dm
from openapi_client.rest import RESTResponse
from urllib3 import HTTPResponse
from processor import access,private_results as private
from processor.process import base
from processor.process.kommonitor.km_indicator_sum import KmIndicatorSum
from processor.process.kommonitor.km_headline_indicator import KmIndicatorHeadline
from pygeoapi_prefect.schemas import ExecuteRequest

COMMON={'contact':'synthetic','datasource':'synthetic','description':'synthetic','updateInterval':'ARBITRARY'}
def metadata(identifier='T',joins=None):
    return dict(indicatorId=identifier,indicatorName=identifier,permissions=['viewer'],ownerId='owner',isPublic=False,applicableDates=['2021-01-01','2022-01-01'],applicableSpatialUnits=joins or [],creationType='COMPUTATION',regionalReferenceValues=[],interpretation='synthetic',isHeadlineIndicator=False,metadata=COMMON,tags=[],topicReference='synthetic',unit='n')
def features(empty=False):
    return {'type':'FeatureCollection','features':[] if empty else [{'type':'Feature','id':'source.7','properties':{'ID':'X','NAME':'X','validStartDate':'2020-01-01','validEndDate':None,'DATE_2021-01-01':2,'DATE_2022-01-01':3},'geometry':{'type':'Point','coordinates':[7,51]}}]}

class PrivateResultTests(unittest.TestCase):
    put_status = 200

    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.stack=ExitStack();self.addCleanup(self.stack.close);self.addCleanup(self.tmp.cleanup)
        self.stack.enter_context(patch.dict(os.environ,{'PROCESS_RESULTS_DIR':self.tmp.name,'PROCESS_DM_CONTEXT_MODE':'request','PA_PRIVATE_RESULT_TARGETS':'[]','KOMMONITOR_DATA_MANAGEMENT_URL':'http://dm.test/management'}))
        context=Flask(__name__).test_request_context(headers={'Authorization':'Bearer synthetic-actor'});context.push();self.addCleanup(context.pop)
        g.user_id='actor';g.verified_identity=True;g.identity_expires=time.time()+1000;g.bearer='synthetic-actor';g.identity_claims={'realm_roles':['creator'],'resource_roles':{},'groups':[]}
        self.stack.enter_context(patch.object(socket.socket,'connect',side_effect=AssertionError('External network forbidden')))
        self.target=metadata();self.unit=dict(permissions=['viewer'],isPublic=True,metadata=COMMON,spatialUnitId='S',spatialUnitLevel='Level',userPermissions=['viewer'])
        self.rows=features();self.effects=[];self.read_headers={'X-Kommonitor-Indicator-Join-Id':'source-join'};self.generation=0
        self.stack.enter_context(patch('openapi_client.rest.RESTClientObject.request',side_effect=self.transport))
        self.request=ExecuteRequest(inputs={'target_indicator_id':'T'})
        policy=access.ProcessingAccessPolicy();policy.bind('KmIndicatorSum',self.request);policy.bind_processor(object.__new__(KmIndicatorSum),self.request)
        code=self.request.properties['access']['processor_code']
        os.environ['PA_PRIVATE_RESULT_TARGETS']=json.dumps([dict(indicatorId='T',spatialUnitId='S',processorId=code['resourceId'],sha256=code['sha256'])])
        policy.bind('KmIndicatorSum',self.request);policy.bind_processor(object.__new__(KmIndicatorSum),self.request)
        self.binding=self.request.properties['access'];self.client=access.make_client(self.binding)
        self.persister=private.PrivatePersister(self.binding,self.client,'job')
        self.body=dict(applicableSpatialUnit='Level',spatial_unit_id='S',permissions=['viewer'],ownerId='owner',isPublic=False,indicatorValues=[{'spatialReferenceKey':'X','valueMapping':[{'timestamp':'2021-01-01','indicatorValue':5}]}])
        self.stack.enter_context(patch.object(private,'producer_authorization',return_value='Bearer synthetic-producer'))
    def transport(self,method,url,**kwargs):
        path=urlsplit(url).path.removeprefix('/management');headers={'Content-Type':'application/json'}
        if method=='PUT':
            body=copy.deepcopy(kwargs['body']) if isinstance(kwargs['body'],dict) else json.loads(kwargs['body']);self.effects.append((body,kwargs['headers']));self.generation+=1
            headers['Location']='T'
            self.target['applicableSpatialUnits']=[dict(spatialUnitId='S',spatialUnitName='Level',permissions=body['permissions'],isPublic=body['isPublic'],ownerId=body['ownerId'],privateResultState='ACTIVE',privateResultGeneration=self.generation)]
            value=''
        elif path=='/indicators/T':value=self.target
        elif path=='/spatial-units/S':value=self.unit
        elif path=='/indicators/I':value=metadata('I',[dict(spatialUnitId='S',spatialUnitName='Level',permissions=['viewer'],isPublic=False,ownerId='owner')])
        elif path.startswith('/indicators/I/S'):
            value=[dict(row['properties'],fid=row['id'].rsplit('.',1)[-1]) for row in self.rows['features']] if path.endswith('/without-geometry') else self.rows
            headers.update(self.read_headers)
        elif path=='/spatial-units/S/allFeatures':value=self.rows
        else:raise AssertionError('Unplanned synthetic route '+path)
        if method=='GET':self.assertNotIn('X-Kommonitor-Producer-Authorization',kwargs.get('headers',{}))
        return RESTResponse(HTTPResponse(body=json.dumps(value).encode(),status=self.put_status if method == 'PUT' else 200,headers=headers))
    def read(self):
        dm.IndicatorsApi(self.client).get_indicator_by_id('I')
        dm.IndicatorsApi(self.client).get_indicator_by_spatial_unit_id_and_id_without_preload_content('I','S')
    def test_real_client_persister_multidate_and_generation_confirmation(self):
        self.read()
        for timestamp in ['2021-01-01','2022-01-01']:
            self.body['indicatorValues'][0]['valueMapping'][0]['timestamp']=timestamp
            body,producer=self.persister.prepare('T',self.body)
            response=dm.IndicatorsApi(self.client).update_indicator_as_body_with_http_info('T',private.IndicatorPutWire.from_wire(body),x_kommonitor_producer_authorization=producer)
            self.persister.confirm('T',body,response)
            self.assertEqual(body['privateResult']['expectedGeneration'],self.generation-1)
            self.assertEqual([x['timestamp'] for x in body['privateResult']['targetTimes']],[timestamp])
            source=body['privateResult']['targetTimes'][0]['sources'][0]
            self.assertEqual(source['sourceJoinId'],'source-join');self.assertEqual(source['usedRecords'][0]['recordId'],'7')
            self.assertEqual(source['usedRecords'][0]['valueTimes'],['2021-01-01','2022-01-01'])
            self.assertEqual(self.effects[-1][1]['Authorization'],'Bearer synthetic-actor');self.assertEqual(self.effects[-1][1]['X-Kommonitor-Producer-Authorization'],'Bearer synthetic-producer')
            self.assertEqual(body['privateResult']['outputDigest'],private.output_digest('T','S',self.effects[-1][0]))
            self.assertEqual(body,self.effects[-1][0])
    def test_unknown_source_missing_join_and_metadata_only_close_before_put(self):
        for path,rows,headers in [('/indicators/I/S',features(),{}),('/indicators/I',metadata('I'),{}),('/unknown/data',{},{}),('/indicators/I/regionalsum',{'sum':55},{})]:
            with self.subTest(path=path):
                self.client.reads=[];self.client.capture_invalid=False
                try:r7=private.capture(path,rows,headers)
                except Exception:self.client.capture_invalid=True;r7=None
                self.client.reads.append({'path':path,'r7':r7})
                with self.assertRaises(PermissionError):self.persister.prepare('T',self.body)
        self.assertFalse(self.effects)
    def test_empty_authorized_input_is_distinct_from_missing_capture(self):
        self.rows=features(True);self.read();body,_=self.persister.prepare('T',self.body)
        self.assertEqual(body['privateResult']['targetTimes'][0]['sources'][0]['usedRecords'],[])
        self.client.reads=[]
        with self.assertRaises(PermissionError):self.persister.prepare('T',self.body)
    def test_actor_target_code_policy_and_body_manipulation_close_before_put(self):
        self.read()
        variants=[('ownerId','attacker'),('isPublic',True),('permissions',['other']),('spatial_unit_id','other'),('privateResult',{})]
        for key,value in variants:
            with self.subTest(key=key):
                body=copy.deepcopy(self.body);body[key]=value
                with self.assertRaises(PermissionError):self.persister.prepare('T',body)
        self.binding['processor_code']['sha256']='f'*64
        with self.assertRaises(PermissionError):self.persister.prepare('T',self.body)
        self.assertFalse(self.effects)
    def test_legacy_join_and_missing_configuration_never_fall_back(self):
        self.read();self.binding['private_targets']=[]
        with self.assertRaises(PermissionError):self.persister.prepare('T',self.body)
        self.target['applicableSpatialUnits']=[dict(spatialUnitId='S',spatialUnitName='Level',isPublic=False,permissions=['viewer'],ownerId='owner')]
        with self.assertRaises(PermissionError):self.persister.prepare('T',self.body)
    def test_fresh_revocation_closes_but_changed_values_and_added_rights_pass(self):
        self.read();manifest={'reads':copy.deepcopy(self.client.reads)}
        self.rows['features'][0]['properties']['DATE_2021-01-01']=999
        self.rows['features'].append(copy.deepcopy(self.rows['features'][0]));self.rows['features'][-1]['properties']['ID']='Y'
        access.ProcessingAccessPolicy().revalidate(manifest,self.binding)
        self.rows['features']=[]
        with self.assertRaises(PermissionError):access.ProcessingAccessPolicy().revalidate(manifest,self.binding)
    def test_marked_source_keeps_actual_historical_revision(self):
        self.read_headers.update({'X-Kommonitor-Private-Result-Generation':'3','X-Kommonitor-Private-Result-Revision':str(uuid.UUID(int=3))});self.read()
        body,_=self.persister.prepare('T',self.body);source=body['privateResult']['targetTimes'][0]['sources'][0]
        self.assertEqual(source['privateResultGeneration'],3);self.assertEqual(source['privateResultRevision'],str(uuid.UUID(int=3)))
    def test_whole_public_output_retains_legacy_path(self):
        self.body['isPublic']=True;self.binding['private_targets']=[]
        self.assertIsNone(self.persister.prepare('T',self.body))
    def test_dated_selectors_and_normalized_record_binding(self):
        source=private.capture('/indicators/I/S/2021/1/2?simplifyGeometries=weak',features(),self.read_headers)['source']
        self.assertEqual(source['readMode'],'DATED');self.assertEqual(source['date'],{'year':2021,'month':1,'day':2});self.assertEqual(source['usedRecords'][0]['geometryDate'],'2021-01-02')
        source=private.capture('/spatial-units/S/singleFeature/X/singleFeatureRecord/7',features(),{})['source']
        self.assertEqual(source['spatialUnitId'],'S');self.assertEqual(source['selector']['parameters']['featureRecordId'],'7')
    def test_generation_tampering_fails_closed(self):
        self.read();body,_=self.persister.prepare('T',self.body)
        for state,generation,owner in [('ACTIVE',2,'owner'),('BLOCKED',1,'owner'),('ACTIVE',1,'other')]:
            self.target['applicableSpatialUnits']=[dict(spatialUnitId='S',spatialUnitName='Level',permissions=['viewer'],isPublic=False,ownerId=owner,privateResultState=state,privateResultGeneration=generation)]
            for status in (200, 201):
                with self.subTest(status=status), self.assertRaises(PermissionError):
                    self.persister.confirm('T',body,NS(status_code=status,headers={}))

    def test_created_put_confirms_generation_and_returns_values(self):
        self.put_status = 201
        request = self.calculation_request()
        job = 'created'
        with ExitStack() as stack:
            stack.enter_context(patch.object(base, 'runtime', NS(flow_run=NS(name='pygeoapi_job_created', id=job))))
            for name in ('setup_logging', 'format_inputs', 'data_management_client', 'store_output_as_file', 'close_logging'):
                stack.enter_context(patch.object(base, name, getattr(base, name).fn))
            base.KommonitorProcess.execute_process_flow(KmIndicatorSum.run.fn, job, request)
        output = json.loads((access.job_directory(job) / 'result-pygeoapi_job_created.json').read_text())
        self.assertEqual(len(self.effects), 1)
        self.assertEqual(output['resultData'], [self.effects[0][0]['indicatorValues']])

    def test_real_standard_and_aggregation_processors_through_flow_and_http(self):
        self.rows['features'].append(copy.deepcopy(self.rows['features'][0]))
        self.rows['features'][1]['id']='source.8';self.rows['features'][1]['properties'].update(ID='Y',NAME='Y',DATE_2021_01_01=99)
        self.rows['features'][1]['properties'].pop('DATE_2021_01_01')
        self.rows['features'][1]['properties']['DATE_2021-01-01']=6
        self.rows['features'][1]['properties']['DATE_2022-01-01']=9
        for cls,extra in [(KmIndicatorSum,{'computation_ids':['I']}),(KmIndicatorHeadline,{'computation_ids_with_polarity':[{'ID':'I','POLARITY':'NORMAL'}],'aggregation_method':'MEAN','computation_method':'RANKEDMINMAX'})]:
            with self.subTest(processor=cls.__name__),ExitStack() as stack:
                values=dict(target_indicator_id='T',target_spatial_units=['S'],target_time={'mode':'ALL','excludeDates':[]},**extra)
                request=ExecuteRequest(inputs={key:([{'value':item} for item in value] if isinstance(value,list) and value and isinstance(value[0],dict) else {'value':value} if isinstance(value,dict) else value) for key,value in values.items()})
                policy=access.ProcessingAccessPolicy()
                os.environ['PA_PRIVATE_RESULT_TARGETS']='[]';policy.bind(cls.__name__,request);policy.bind_processor(object.__new__(cls),request)
                code=request.properties['access']['processor_code']
                os.environ['PA_PRIVATE_RESULT_TARGETS']=json.dumps([dict(indicatorId='T',spatialUnitId='S',processorId=code['resourceId'],sha256=code['sha256'])])
                policy.bind(cls.__name__,request);policy.bind_processor(object.__new__(cls),request)
                self.generation=0;self.effects=[]
                self.target['applicableSpatialUnits']=[]
                job=cls.__name__
                stack.enter_context(patch.object(base,'runtime',NS(flow_run=NS(name='pygeoapi_job_'+job,id=job))))
                for name in ('setup_logging','format_inputs','data_management_client','store_output_as_file','close_logging'):
                    stack.enter_context(patch.object(base,name,getattr(base,name).fn))
                base.KommonitorProcess.execute_process_flow(cls.run.fn,job,request)
                self.assertEqual(len(self.effects),1)
                body,headers=self.effects[0]
                self.assertEqual(body['privateResult']['codeBindings'],[code]);self.assertEqual(body['privateResult']['actorSubject'],'actor')
                self.assertEqual(len(body['privateResult']['targetTimes']),2)
                self.assertEqual(body['privateResult']['outputDigest'],private.output_digest('T','S',body))
                by_id={row['spatialReferenceKey']:row['valueMapping'] for row in body['indicatorValues']}
                expected={'X':[2,3],'Y':[6,9]} if cls is KmIndicatorSum else {'X':[0,0],'Y':[1,1]}
                for identifier,values in expected.items():self.assertEqual([v['indicatorValue'] for v in sorted(by_id[identifier],key=lambda v:v['timestamp'])],values)
                manifest=json.loads((access.job_directory(job)/'.access.json').read_text())
                self.assertTrue(any(r.get('r7',{}).get('source',{}).get('selector',{}).get('type')=='VALUES_WITHOUT_GEOMETRY' for r in manifest['reads']))
                self.assertNotIn('synthetic-producer',json.dumps(manifest))
                self.effects=[]
                wire,producer=base.KommonitorProcess.prepare_process_handoff(cls.run,job,request,spatial_unit_id='S',target_times=['2021-01-01','2022-01-01'])
                self.assertFalse(self.effects)
                actual={row['spatialReferenceKey']:{v['timestamp']:v['indicatorValue'] for v in row['valueMapping']} for row in wire.to_dict()['indicatorValues']}
                self.assertEqual(actual,{row['spatialReferenceKey']:{v['timestamp']:v['indicatorValue'] for v in row['valueMapping']} for row in body['indicatorValues']})
                self.assertEqual(producer,'Bearer synthetic-producer')

    def test_private_inputs_cannot_be_published_and_catalogue_cannot_disappear(self):
        self.read();self.binding['private_targets']=[];self.body['isPublic']=True
        with self.assertRaises(PermissionError):self.persister.prepare('T',self.body)
        self.body['isPublic']=False
        self.client.reads.append({'path':'/spatial-units','r7':private.capture('/spatial-units',[],{})})
        with self.assertRaises(PermissionError):self.persister.prepare('T',self.body)

    def test_in_memory_bound_calculation_returns_complete_typed_put_without_write(self):
        request=self.calculation_request()
        self.target['applicableSpatialUnits']=[dict(spatialUnitId='S',spatialUnitName='Level',permissions=['viewer'],isPublic=False,ownerId='owner',privateResultState='ACTIVE',privateResultGeneration=3)]
        self.generation=3
        with ExitStack() as stack:
            stack.enter_context(patch.object(base,'runtime',NS(flow_run=NS(name='pygeoapi_job_handoff',id='handoff'))))
            for name in ('setup_logging','format_inputs','data_management_client','store_output_as_file','close_logging'):
                stack.enter_context(patch.object(base,name,getattr(base,name).fn))
            # The baseline has only the ordinary writer. Exercise that real
            # calculation/HTTP path for RED, rather than an absent-method error.
            handoff=getattr(base.KommonitorProcess,'prepare_process_handoff',None)
            if handoff is None:
                result=base.KommonitorProcess.execute_process_flow(KmIndicatorSum.run.fn,'handoff',request)
            else:
                result=handoff(KmIndicatorSum.run,'handoff',request,spatial_unit_id='S',target_times=['2021-01-01','2022-01-01'])
        self.assertEqual(self.effects,[], 'Preparing a complete in-memory PUT must not send ordinary HTTP PUT')
        wire,producer=result
        self.assertIsInstance(wire,private.IndicatorPutWire)
        self.assertEqual(producer,'Bearer synthetic-producer')
        body=dm.ApiClient().sanitize_for_serialization(wire)
        self.assertEqual({v['timestamp']:v['indicatorValue'] for v in body['indicatorValues'][0]['valueMapping']},{'2021-01-01':2,'2022-01-01':3})
        self.assertEqual([t['timestamp'] for t in body['privateResult']['targetTimes']],['2021-01-01','2022-01-01'])
        self.assertEqual(body['privateResult']['expectedGeneration'],3)
        self.assertEqual(body['privateResult']['codeBindings'],[request.properties['access']['processor_code']])
        self.assertEqual(body['privateResult']['actorSubject'],'actor')
        self.assertTrue(any(s['sourceJoinId']=='source-join' for s in body['privateResult']['targetTimes'][0]['sources'] if s['resourceType']=='INDICATOR'))
        self.assertEqual(body['privateResult']['outputDigest'],private.output_digest('T','S',body))
        self.assertFalse(access.job_directory('handoff').exists())

    def test_closed_targets_and_forged_request_controls_never_authorize_handoff_or_normal_write(self):
        request=self.calculation_request()
        request.properties['maintenance']={'verified':True,'ticket':'forged','expectedGeneration':3}
        request.properties['access']['maintenance_verified']=True
        for state in ('BLOCKED','FAILED'):
            self.target['applicableSpatialUnits']=[dict(spatialUnitId='S',spatialUnitName='Level',permissions=['viewer'],isPublic=False,ownerId='owner',privateResultState=state,privateResultGeneration=3)]
            with self.subTest(state=state),ExitStack() as stack:
                stack.enter_context(patch.object(base,'runtime',NS(flow_run=NS(name='pygeoapi_job_closed',id='closed'))))
                for name in ('setup_logging','format_inputs','data_management_client','store_output_as_file','close_logging'):
                    stack.enter_context(patch.object(base,name,getattr(base,name).fn))
                with self.assertRaises(PermissionError):
                    base.KommonitorProcess.execute_process_flow(KmIndicatorSum.run.fn,'closed',request)
                with self.assertRaises(PermissionError):
                    base.KommonitorProcess.prepare_process_handoff(KmIndicatorSum.run,'closed',request,spatial_unit_id='S',target_times=['2021-01-01','2022-01-01'])
        self.assertFalse(self.effects)
        self.assertFalse((access.job_directory('closed')/'.access.json').exists())

    def test_handoff_rejects_expired_identity_unbound_callable_and_incomplete_times(self):
        request=self.calculation_request()
        call=lambda **kw: base.KommonitorProcess.prepare_process_handoff(KmIndicatorSum.run,'handoff',request,spatial_unit_id='S',**kw)
        for times in ([],['2021-01-01'],['2021-01-01','2022-01-01','2023-01-01'],['2021-01-01','2021-01-01']):
            with self.subTest(times=times),self.assertRaises(PermissionError):call(target_times=times)
        fake=Mock()
        with self.assertRaises(PermissionError):
            base.KommonitorProcess.prepare_process_handoff(fake,'handoff',request,spatial_unit_id='S',target_times=['2021-01-01','2022-01-01'])
        fake.assert_not_called()
        g.identity_expires=time.time()-1
        with self.assertRaises(PermissionError):call(target_times=['2021-01-01','2022-01-01'])
        self.assertFalse(self.effects)
        self.assertFalse(access.job_directory('handoff').exists())

    def test_handoff_requires_identity_from_existing_introspection_validator(self):
        from processor import auth
        from authlib.oauth2.rfc6750 import InvalidTokenError
        validator=auth.KomMonitorIntrospectTokenValidator()
        claims={'active':True,'sub':'actor','exp':time.time()+60,'realm_access':{'roles':['kommonitor-creator']}}
        response=Mock();response.json.return_value=claims;response.content=b'synthetic-introspection'
        g.verified_identity=False
        with patch.object(auth.requests,'post',return_value=response):
            token=validator.introspect_token('Bearer synthetic-actor')
            self.assertFalse(g.verified_identity)
            validator.validate_token(token,[],None)
        request=self.calculation_request()
        wire,_=base.KommonitorProcess.prepare_process_handoff(KmIndicatorSum.run,'introspected',request,spatial_unit_id='S',target_times=['2021-01-01','2022-01-01'])
        self.assertEqual(wire.to_dict()['privateResult']['actorSubject'],'actor')
        response.json.return_value=dict(claims,active=False)
        with patch.object(auth.requests,'post',return_value=response):
            token=validator.introspect_token('Bearer synthetic-actor')
            with self.assertRaises(InvalidTokenError):validator.validate_token(token,[],None)
        with self.assertRaises(PermissionError):
            base.KommonitorProcess.prepare_process_handoff(KmIndicatorSum.run,'introspected',request,spatial_unit_id='S',target_times=['2021-01-01','2022-01-01'])
        self.assertFalse(self.effects)

    def test_handoff_reuses_lossless_wire_for_nodata_and_rejects_partial_or_multiple_results(self):
        self.read()
        self.body['indicatorValues'][0]['valueMapping'].append({'timestamp':'2022-01-01','indicatorValue':None})
        wire,producer=self.persister.prepare_handoff('T',[self.body],'S',['2022-01-01','2021-01-01'])
        original=wire.to_dict()
        self.assertIsNone(original['indicatorValues'][0]['valueMapping'][1]['indicatorValue'])
        self.body['indicatorValues'][0]['valueMapping'][0]['indicatorValue']=999
        self.assertEqual(wire.to_dict(),original)
        altered=wire.to_dict();altered['permissions']=[]
        self.assertEqual(wire.to_dict(),original)
        self.assertEqual(producer,'Bearer synthetic-producer')
        for results,spatial in (([], 'S'),([self.body,self.body],'S'),([self.body],'other')):
            with self.assertRaises(PermissionError):self.persister.prepare_handoff('T',results,spatial,['2021-01-01','2022-01-01'])
        self.assertFalse(self.effects)

    def test_operator_recovery_materializes_the_closed_join_at_the_ticket_generation(self):
        invocation, claims = self.recovery_invocation()
        target = invocation['target']
        for state in ('BLOCKED', 'FAILED'):
            with self.subTest(state=state):
                self.target['applicableSpatialUnits'][0]['privateResultState'] = state
                prepared = self.prepare_recovery(invocation, claims)
                body = prepared['body']
                manifest = body['privateResult']
                self.assertEqual(prepared['producerAuthorization'], 'Bearer synthetic-producer')
                self.assertEqual(manifest['actorSubject'], 'actor')
                self.assertEqual(manifest['expectedGeneration'], target['generation'])
                self.assertEqual(manifest['writeId'], target['ticketId'])
                self.assertEqual([value['timestamp'] for value in manifest['targetTimes']], target['targetTimes'])
                self.assertEqual(manifest['outputDigest'], private.output_digest('T', 'S', body))
                self.assertEqual([value['indicatorValue'] for value in sorted(
                    body['indicatorValues'][0]['valueMapping'], key=lambda value: value['timestamp'])], [2, 3])
        self.assertFalse(self.effects)
        self.assertFalse(access.job_directory(target['ticketId']).exists())

    def test_operator_recovery_checks_fresh_actor_target_time_policy_and_code(self):
        from authlib.oauth2.rfc6750 import InvalidTokenError

        invocation, claims = self.recovery_invocation()
        for change in (dict(sub='other'), dict(active=False), dict(exp=time.time()-1),
                       dict(username='service-account-fixture'), dict(grant_type='client_credentials')):
            with self.subTest(change=change), self.assertRaises((PermissionError, InvalidTokenError)):
                self.prepare_recovery(invocation, dict(claims, **change))
        with self.assertRaises(InvalidTokenError):
            self.prepare_recovery(invocation, claims, status=307)
        for key, value in (('generation', 8), ('ownerId', 'other'), ('spatialUnitName', 'Other'),
                           ('permissions', []), ('pendingRevision', 'forged')):
            altered = dict(invocation, target=dict(invocation['target'], **{key: value}))
            with self.subTest(key=key), self.assertRaises(PermissionError):
                self.prepare_recovery(altered, claims)
        inputs = copy.deepcopy(invocation['input'])
        inputs['inputs']['target_time']['value']['includeDates'] = ['2021-01-01']
        with self.assertRaises(PermissionError):
            self.prepare_recovery(dict(invocation, input=inputs), claims)
        targets = json.loads(os.environ['PA_PRIVATE_RESULT_TARGETS'])
        targets[0]['sha256'] = 'b' * 64
        with patch.dict(os.environ, {'PA_PRIVATE_RESULT_TARGETS': json.dumps(targets)}), \
                patch('processor.private_result_recovery.import_module') as importer:
            with self.assertRaises(PermissionError):
                self.prepare_recovery(invocation, claims)
            importer.assert_not_called()
        self.assertFalse(self.effects)

    def test_operator_recovery_process_stdout_is_bounded_and_sanitized(self):
        for data in (b'not-json synthetic-secret', b'{"target":{},"target":{}}',
                     b' ' * (1024 * 1024 + 1)):
            result = subprocess.run([sys.executable, '-B', '-m', 'processor.private_result_recovery'],
                                    input=data, capture_output=True, timeout=20)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(json.loads(result.stdout), {'status': 'recovery_failed'})
            self.assertEqual(result.stderr, b'')

        child = """
import os
from processor import private_result_recovery as recovery
def compute(_invocation):
    print('ordinary processor diagnostic')
    os.write(1, b'native output')
    os.write(2, b'native error')
    return {'body': {}, 'producerAuthorization': 'Bearer synthetic-producer'}
recovery.prepare = compute
raise SystemExit(recovery.main())
"""
        result = subprocess.run([sys.executable, '-B', '-c', child], input=b'{}',
                                capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {'body': {}, 'producerAuthorization': 'Bearer synthetic-producer'})
        self.assertEqual(result.stderr, b'')

    def prepare_recovery(self, invocation, claims, status=200):
        from processor import auth, private_result_recovery

        response = Mock(status_code=status)
        response.json.return_value = claims
        response.content = b'synthetic-introspection'
        with patch.object(auth.requests, 'post', return_value=response) as introspect:
            result = private_result_recovery.prepare(invocation)
            self.assertFalse(introspect.call_args.kwargs['allow_redirects'])
            return result

    def recovery_invocation(self):
        self.calculation_request()
        self.target['applicableSpatialUnits'] = [dict(spatialUnitId='S', spatialUnitName='Level',
            permissions=['viewer'], isPublic=False, ownerId='owner', privateResultState='BLOCKED',
            privateResultGeneration=7)]
        target_times = ['2021-01-01', '2022-01-01']
        target = dict(ticketId=str(uuid.UUID(int=11)), pendingRevision=str(uuid.UUID(int=12)), indicatorId='T',
                      spatialUnitId='S', spatialUnitName='Level', generation=7, targetTimes=target_times,
                      actorSubject='actor', ownerId='owner', permissions=['viewer'])
        inputs = dict(target_indicator_id='T', target_spatial_units=['S'], computation_ids=['I'],
                      target_time={'value': {'mode': 'DATES', 'includeDates': target_times, 'excludeDates': []}})
        claims = {'active': True, 'sub': 'actor', 'username': 'fixture-person', 'exp': time.time() + 60,
                  'realm_access': {'roles': ['kommonitor-creator']}}
        return dict(target=target, input={'processId': 'KmIndicatorSum', 'inputs': inputs},
                    actorAuthorization='Bearer synthetic-actor'), claims

    def calculation_request(self):
        request=ExecuteRequest(inputs=dict(target_indicator_id='T',target_spatial_units=['S'],target_time={'value':{'mode':'ALL','excludeDates':[]}},computation_ids=['I']))
        policy=access.ProcessingAccessPolicy()
        os.environ['PA_PRIVATE_RESULT_TARGETS']='[]'
        policy.bind('KmIndicatorSum',request);policy.bind_processor(object.__new__(KmIndicatorSum),request)
        code=request.properties['access']['processor_code']
        os.environ['PA_PRIVATE_RESULT_TARGETS']=json.dumps([dict(indicatorId='T',spatialUnitId='S',processorId=code['resourceId'],sha256=code['sha256'])])
        policy.bind('KmIndicatorSum',request);policy.bind_processor(object.__new__(KmIndicatorSum),request)
        return request

    def test_full_wire_preserves_values_nodata_types_rights_and_provenance(self):
        self.read();self.body['indicatorValues'][0].update(valueType='NUMERIC')
        self.body['indicatorValues'][0]['valueMapping'] += [{'timestamp':'2022-01-01','indicatorValue':None}]
        body,producer=self.persister.prepare('T',self.body)
        dm.IndicatorsApi(self.client).update_indicator_as_body_with_http_info('T',private.IndicatorPutWire.from_wire(body),x_kommonitor_producer_authorization=producer)
        self.assertEqual(self.effects[-1][0],body)
        for key,value in [('ownerId','other'),('permissions',[]),('isPublic',True),('applicableSpatialUnit','other')]:
            altered=copy.deepcopy(body);altered[key]=value
            self.assertNotEqual(private.output_digest('T','S',body),private.output_digest('T','S',altered))
        self.assertNotEqual(private.output_digest('T','S',body),private.output_digest('other','S',body))
        self.assertNotEqual(private.output_digest('T','S',body),private.output_digest('T','other',body))


class ProducerTests(unittest.TestCase):
    def setUp(self):
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.secret=Path(self.tmp.name)/'synthetic-secret';self.secret.write_text('synthetic-own-test-only');self.secret.chmod(0o600)
        self.env={'PRIVATE_RESULT_PRODUCER_CLIENT_ID':'kommonitor-private-result-pa','PRIVATE_RESULT_PRODUCER_SUBJECT':'synthetic-producer-sub','PRIVATE_RESULT_PRODUCER_AUDIENCE':'dm','PRIVATE_RESULT_PRODUCER_ISSUER':'https://public.test/realms/test','PRIVATE_RESULT_PRODUCER_SECRET_FILE':str(self.secret)}
        self.stack.enter_context(patch.dict(os.environ,self.env))
        from processor import auth
        self.stack.enter_context(patch.object(auth,'KC_URL','http://internal.test'))
        self.stack.enter_context(patch.object(auth,'KC_REALM_NAME','test'))
        self.stack.enter_context(patch.object(socket.socket,'connect',side_effect=AssertionError('External network forbidden')))
        self.token={'access_token':'synthetic-producer-only','token_type':'Bearer','expires_in':60}
        self.claims={'active':True,'sub':'synthetic-producer-sub','iss':self.env['PRIVATE_RESULT_PRODUCER_ISSUER'],'azp':self.env['PRIVATE_RESULT_PRODUCER_CLIENT_ID'],'aud':['dm'],'exp':time.time()+60,'resource_access':{'dm':{'roles':['private-result-producer']}}}
    def execute(self,claims=None,token=None,status=200):
        a=Mock(status_code=status);a.json.return_value=self.token if token is None else token
        b=Mock(status_code=200);b.json.return_value=self.claims if claims is None else claims
        with patch.object(private.requests,'post',side_effect=[a,b]) as post:
            result=private.producer_authorization()
            self.assertEqual([c.args[0] for c in post.call_args_list],['http://internal.test/realms/test/protocol/openid-connect/token','http://internal.test/realms/test/protocol/openid-connect/token/introspect'])
            for call in post.call_args_list:self.assertEqual(call.kwargs['timeout'],5);self.assertIs(call.kwargs['allow_redirects'],False)
            return result
    def test_fixed_public_issuer_internal_transport_and_private_secret(self):
        self.assertEqual(self.execute(),'Bearer synthetic-producer-only')
    def test_actor_producer_audience_issuer_roles_expiry_and_redirect_manipulations(self):
        for key,value in [('active',False),('sub','other'),('azp','other'),('iss','http://internal.test/realms/test'),('aud',['other']),('exp',time.time()-1),('nbf',time.time()+300),('groups',['fach']),('realm_access',{'roles':['creator']}),('resource_access',{'dm':{'roles':[]}}),('resource_access',{'dm':{'roles':['private-result-producer','viewer']}}),('resource_access',{'dm':{'roles':['private-result-producer']},'other':{'roles':['creator']}})]:
            with self.subTest(key=key):
                claims=copy.deepcopy(self.claims);claims[key]=value
                with self.assertRaisesRegex(PermissionError,'Private result producer unavailable'):self.execute(claims=claims)
        for status in (302,401,503):
            with self.assertRaises(PermissionError):self.execute(status=status)
        with self.assertRaises(PermissionError):self.execute(token=dict(self.token,expires_in=300))
    def test_missing_configuration_permissive_file_and_symlink_close(self):
        with patch.dict(os.environ,{'PRIVATE_RESULT_PRODUCER_CLIENT_ID':'other'}),patch.object(private.requests,'post') as post:
            with self.assertRaises(PermissionError):private.producer_authorization()
            post.assert_not_called()
        self.secret.chmod(0o644)
        with self.assertRaises(PermissionError):self.execute()
        self.secret.chmod(0o600);link=Path(self.tmp.name)/'link';link.symlink_to(self.secret)
        with patch.dict(os.environ,{'PRIVATE_RESULT_PRODUCER_SECRET_FILE':str(link)}):
            with self.assertRaises(PermissionError):self.execute()

class CanonicalVectors(unittest.TestCase):
    def test_shared_valid_and_invalid_wire_examples_and_actual_serialization(self):
        from jsonschema import Draft7Validator,FormatChecker
        directory=Path(__file__).parent
        original=json.loads((directory/'private-result-schemas-v1.json').read_text())
        def nullable(value):
            if isinstance(value,list):return [nullable(v) for v in value]
            if not isinstance(value,dict):return value
            result={key:nullable(v) for key,v in value.items() if key!='nullable'}
            return {'anyOf':[{'type':'null'},result]} if value.get('nullable') else result
        schema=nullable(original)
        schema['$ref']='#/components/schemas/PrivateResultWriteInput'
        validator=Draft7Validator(schema,format_checker=FormatChecker())
        fixture=json.loads((directory/'private-result-wire-v1.json').read_text())
        for case in fixture['cases']:
            with self.subTest(id=case['id']):
                self.assertEqual(not list(validator.iter_errors(case['body']['privateResult'])),case['schemaValid'])
                if case['schemaValid']:
                    wire=private.IndicatorPutWire.from_wire(case['body'])
                    self.assertEqual(dm.ApiClient().sanitize_for_serialization(wire),case['body'])

    def test_all_shared_literals_and_digest_vectors(self):
        fixture=json.loads((Path(__file__).parent/'private-result-wire-v1.json').read_text())
        import rfc8785,hashlib
        for vector in fixture['rfc8785Vectors']:
            with self.subTest(id=vector['id']):
                actual=rfc8785.dumps(json.loads(vector['inputJson'],parse_int=float,parse_float=float))
                self.assertEqual(actual,vector['canonicalUtf8'].encode());self.assertEqual(hashlib.sha256(actual).hexdigest(),vector['sha256'])
        cases={c['id']:c for c in fixture['cases']}
        for vector in fixture['outputDigestVectors']:
            case=cases[vector['caseId']];self.assertEqual(private.output_digest(case['indicatorId'],case['body']['privateResult']['targetSpatialUnitId'],case['body']),vector['sha256'])
        for value in [float('nan'),float('inf'),'\ud800']:
            with self.assertRaises((ValueError,rfc8785.CanonicalizationError)):private.output_digest('T','S',{'value':value})

if __name__=='__main__':unittest.main(verbosity=2)
