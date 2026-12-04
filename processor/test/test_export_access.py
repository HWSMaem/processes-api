"""Open each offered format produced by real exporters using controlled DM reads."""
import json
import logging
import os
import shutil
import socket
import tempfile
import time
import unittest
import zipfile
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch

import geopandas as gpd
import pandas as pd
import openapi_client as dm
from processor.process.base import KommonitorProcessConfig
from processor.process.export.single_export import SingleExport
from processor.process.export.multiple_export import MultipleExport
from processor.process.export.spatial_unit_export import SpatialUnitExport
from processor.process import base_export, base
from processor import access
from pygeoapi_prefect.schemas import ExecuteRequest
from flask import Flask, g
from openapi_client.rest import RESTResponse
from urllib3 import HTTPResponse


def features(ids):
    return {'type': 'FeatureCollection', 'features': [
        {'type': 'Feature', 'id': key, 'properties': {
            'ID': key, 'NAME': key, 'fid': str(index + 1),
            'DATE_2020-01-01': 10 + index, 'DATE_2021-01-01': 90 + index,
            'validStartDate': '2000-01-01', 'validEndDate': None},
         'geometry': {'type': 'Point', 'coordinates': [7 + index, 51]}}
        for index, key in enumerate(ids)]}


class ExportFilesTests(unittest.TestCase):
    def test_revalidation_negotiates_metadata_and_feature_reads(self):
        sources = {'/public/indicators/i': 'application/json',
                   '/public/georesources/g/2026/1/1': 'application/octet-stream'}

        def response(method, url, *, headers, **kwargs):
            self.assertEqual(method, 'GET')
            prefix = 'http://dm.test/management'
            self.assertTrue(url.startswith(prefix))
            required = sources[url.removeprefix(prefix)]
            accepted = {media.strip() for media in headers.get('Accept', '').split(',')}
            status = 200 if required in accepted else 500
            return RESTResponse(HTTPResponse(body=b'{}', status=status,
                                             headers={'Content-Type': required}))

        with patch.dict(os.environ, {'KOMMONITOR_DATA_MANAGEMENT_URL': 'http://dm.test/management/'}), \
             patch('openapi_client.rest.RESTClientObject.request', side_effect=response):
            access.ProcessingAccessPolicy().revalidate(
                {'reads': [{'path': path, 'contributions': []} for path in sources]}, {'mode': 'public'})

    def run_export(self, cls, inputs, ids):
        metadata = NS(indicator_name='Indicator', applicable_dates=['2020-01-01', '2021-01-01'],
                      applicable_spatial_units=[NS(spatial_unit_id='s', spatial_unit_name='Spatial')])
        geo_metadata = NS(dataset_name='Geo', is_poi=True, is_loi=False, is_aoi=False)
        raw = NS(data=json.dumps(features(ids)).encode())
        client = dm.ApiClient(dm.Configuration(host='http://test.invalid', access_token='test-only'))
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(dm.IndicatorsApi, 'get_indicator_by_id', return_value=metadata), \
             patch.object(dm.IndicatorsApi, 'get_indicator_by_spatial_unit_id_and_id_without_preload_content', return_value=raw), \
             patch.object(dm.GeoresourcesApi, 'get_georesource_by_id', return_value=geo_metadata), \
             patch.object(dm.GeoresourcesApi, 'get_all_georesource_features_by_id_without_preload_content', return_value=raw):
            result = cls.run.fn(KommonitorProcessConfig('one', inputs, '', ''), logging.getLogger('export-test'), client, directory)
            self.assertFalse(isinstance(result, dict) and result.get('status') == 'failed', result)
            files = list(Path(directory).rglob('*'))
            self.assertTrue(files)
            for file in files:
                if file.suffix == '.csv':
                    frame = pd.read_csv(file)
                elif file.suffix == '.xlsx':
                    frame = pd.read_excel(file)
                elif file.suffix in ('.gpkg', '.geojson', '.shp'):
                    frame = gpd.read_file(file)
                    self.assertEqual(frame.crs.to_epsg(), 3857)
                    if ids:
                        self.assertAlmostEqual(frame.geometry.iloc[0].x, 779236.43555, places=3)
                    if file.suffix == '.shp':
                        mapping = json.loads(file.with_suffix('.fields.json').read_text())
                        frame.rename(columns={v: k for k, v in mapping.items()}, inplace=True)
                    if file.suffix == '.geojson' and not ids:
                        document = json.loads(file.read_text())
                        self.assertIn('ID', document['schema']['properties'])
                        self.assertEqual(document['features'], [])
                        continue
                else:
                    continue
                self.assertEqual(set(frame['ID'].astype(str)), set(ids), file)
                date_columns = [c for c in frame.columns if c.startswith('DATE_')]
                if 'Geo' not in file.name and date_columns:
                    self.assertNotIn('DATE_2020-01-01', date_columns)
                    if ids:
                        self.assertEqual(list(frame['DATE_2021-01-01']), [90 + i for i in range(len(ids))])
                if 'Datum' in frame:
                    self.assertEqual(set(frame['Datum']), {'DATE_2021-01-01'} if ids else set())
                    self.assertEqual(list(frame['Indicator']), [90 + i for i in range(len(ids))])
            return [p.suffix for p in files if p.is_file()]

    def test_all_three_exports_positive_empty_and_xy(self):
        for ids in (['X'], [], ['X', 'Y']):
            indicator = {'indicator_id': 'i', 'spatial_unit_ids': ['s'],
                         'target_time': {'mode': 'SINGLE', 'include_dates': ['2021-01-01']},
                         'download_format': ['CSV', 'EXCEL', 'GEOJSON', 'GEOPACKAGE', 'SHAPE']}
            with self.subTest(export='single', ids=ids):
                self.run_export(SingleExport, {'single_export': {'crs': 'EPSG:3857', 'indicators': [indicator],
                    'georessources': [{'georessource_id': 'g', 'target_time': {'mode': 'ALL'},
                                      'download_format': indicator['download_format']}]}}, ids)
            with self.subTest(export='multiple', ids=ids):
                self.run_export(MultipleExport, {'multiple_export': {'crs': 'EPSG:3857', 'indicators': [indicator]}}, ids)
            with self.subTest(export='spatial', ids=ids):
                self.run_export(SpatialUnitExport, {'spatial_unit': {'crs': 'EPSG:3857', 'spatial_unit_id': 's',
                    'indicators': [indicator], 'download_format': ['CSV', 'EXCEL', 'GEOPACKAGE']}}, ids)

    def test_actual_export_flow_zip_public_private_and_failure(self):
        app = Flask(__name__)
        metadata = NS(indicator_name='Indicator', applicable_dates=['2020-01-01', '2021-01-01'],
                      applicable_spatial_units=[NS(spatial_unit_id='s', spatial_unit_name='Spatial')])
        for private in (False, True):
            for cls in (SingleExport, MultipleExport, SpatialUnitExport):
                for ids in (['X'], [], ['X', 'Y']):
                    with self.subTest(private=private, process=cls.__name__, ids=ids), tempfile.TemporaryDirectory() as root, ExitStack() as stack:
                        stack.enter_context(patch.dict(os.environ, {'PROCESS_RESULTS_DIR': root,
                            'PROCESS_DM_CONTEXT_MODE': 'request',
                            'KOMMONITOR_DATA_MANAGEMENT_URL': 'http://dm.test/management/'}))
                        stack.enter_context(app.test_request_context(headers={'Authorization': 'Bearer test-only'} if private else {}))
                        if private:
                            g.user_id = 'A'
                            g.verified_identity = True
                            g.identity_expires = time.time() + 3600
                            g.bearer = 'test-only'
                            g.identity_claims = {'realm_roles': ['kommonitor-creator'], 'resource_roles': {}, 'groups': []}
                        stack.enter_context(patch.object(socket.socket, 'connect', side_effect=AssertionError('external test network prohibited')))
                        origin = {'revision': '11111111-1111-4111-8111-111111111111'}
                        def response(method, url, **kwargs):
                            if private:
                                self.assertEqual(kwargs['headers'].get('Authorization'), 'Bearer test-only')
                            else:
                                self.assertNotIn('Authorization', kwargs['headers'])
                            headers = {'Content-Type': 'application/json'}
                            if private and '/indicators/i/s' in url:
                                headers.update({'X-KomMonitor-Indicator-Join-Id': 'join-one',
                                    'X-KomMonitor-Private-Result-Generation': '1',
                                    'X-KomMonitor-Private-Result-Revision': origin['revision']})
                            return RESTResponse(HTTPResponse(body=json.dumps(features(ids)).encode(), status=200,
                                                headers=headers))
                        stack.enter_context(patch('openapi_client.rest.RESTClientObject.request', side_effect=response))
                        stack.enter_context(patch.object(dm.IndicatorsApi, 'get_indicator_by_id', return_value=metadata))
                        stack.enter_context(patch.object(dm.IndicatorsPublicApi, 'get_public_indicator_by_id', return_value=metadata))
                        stack.enter_context(patch.object(dm.GeoresourcesApi, 'get_georesource_by_id', return_value=NS(dataset_name='Geo')))
                        stack.enter_context(patch.object(dm.GeoresourcesPublicApi, 'get_public_georesource_by_id', return_value=NS(dataset_name='Geo')))
                        job = ('private-' if private else 'public-') + cls.__name__ + '-' + (''.join(ids) or 'empty')
                        stack.enter_context(patch.object(base_export, 'runtime', NS(flow_run=NS(name='pygeoapi_job_' + job, id=job))))
                        for name in ('setup_logging', 'format_inputs', 'data_management_client', 'store_output_as_file', 'close_logging'):
                            stack.enter_context(patch.object(base_export, name, getattr(base, name).fn))
                        indicator = {'indicator_id': 'i', 'spatial_unit_ids': ['s'],
                            'target_time': {'mode': 'SINGLE', 'include_dates': ['2021-01-01']},
                            'download_format': ['CSV', 'EXCEL', 'GEOJSON', 'GEOPACKAGE', 'SHAPE']}
                        if cls is SingleExport:
                            inputs = {'single_export': {'crs': 'EPSG:3857', 'indicators': [indicator], 'georessources': [
                                {'georessource_id': 'g', 'target_time': {'mode': 'ALL'},
                                 'download_format': indicator['download_format']}]}}
                        elif cls is MultipleExport:
                            inputs = {'multiple_export': {'crs': 'EPSG:3857', 'indicators': [indicator]}}
                        else:
                            inputs = {'spatial_unit': {'crs': 'EPSG:3857', 'spatial_unit_id': 's', 'indicators': [indicator],
                                                       'download_format': ['CSV', 'EXCEL', 'GEOPACKAGE']}}
                        request = ExecuteRequest(inputs={name: {'value': value} for name, value in inputs.items()})
                        policy = access.ProcessingAccessPolicy()
                        policy.bind(cls.__name__, request)
                        policy.bind_processor(object.__new__(cls), request)
                        try:
                            descriptor = base_export.ExportProcess.execute_process_flow(cls.run.fn, job, request)
                        except RuntimeError:
                            self.fail((access.job_directory(job) / 'log.txt').read_text())
                        result = json.loads(access.bound_file(job, descriptor['results'][0]['filename']).read_bytes())
                        self.assertEqual(result['status'], 'successful')
                        self.assertEqual(result['file']['href'].split('/')[-1], job)
                        archive = access.bound_file(job, 'export_data.zip')
                        with zipfile.ZipFile(archive) as zipped:
                            self.assertTrue(zipped.namelist())
                            self.assertFalse(any('error' in name for name in zipped.namelist()))
                            extracted = Path(root) / 'opened'
                            zipped.extractall(extracted)
                            datafiles = [file for file in extracted.rglob('*') if file.suffix in {'.csv', '.gpkg'}]
                            self.assertTrue(datafiles)
                            for file in datafiles:
                                frame = pd.read_csv(file) if file.suffix == '.csv' else gpd.read_file(file)
                                self.assertEqual(set(frame['ID']), set(ids))
                        manifest = json.loads((access.job_directory(job) / '.access.json').read_text())
                        self.assertNotIn('test-only', json.dumps(manifest))
                        policy.revalidate(manifest, request.properties['access'])
                        if private:
                            origin['revision'] = '22222222-2222-4222-8222-222222222222'
                            with self.assertRaises(PermissionError):
                                policy.revalidate(manifest, request.properties['access'])
                            origin['revision'] = '11111111-1111-4111-8111-111111111111'
                        if private and ids == ['X']:
                            def replace_after_export(**kwargs):
                                result = cls.run.fn(**kwargs)
                                origin['revision'] = '22222222-2222-4222-8222-222222222222'
                                return result
                            # The real flow must refuse to publish ZIP/result bytes
                            # when its captured source is replaced before completion.
                            with self.assertRaises(RuntimeError):
                                base_export.ExportProcess.execute_process_flow(replace_after_export, job, request)
                            self.assertFalse((access.job_directory(job) / '.access.json').exists())
                            self.assertFalse(archive.exists())
                            origin['revision'] = '11111111-1111-4111-8111-111111111111'
                        # A failed run cannot turn into a successful ZIP result.
                        def failure(**kwargs):
                            return {'status': 'failed', 'error': 'controlled failure'}
                        with self.assertRaises(RuntimeError):
                            base_export.ExportProcess.execute_process_flow(failure, job, request)
                        self.assertFalse((access.job_directory(job) / '.access.json').exists())
                        self.assertFalse(archive.exists())

    def test_xy_time_case_keeps_actual_undated_geometry_for_each_value_time(self):
        # The topology is simulated at the DM adapter. A dated reference would
        # expose X in 2024; the actually offered undated endpoint exposes Y.
        data = features(['Y'])
        data['features'][0]['geometry']['coordinates'] = [7.21, 51.15]
        data['features'][0]['properties'] = {'ID': 'Y', 'NAME': 'Y', 'fid': 'record-Y',
            'validStartDate': '2020-01-01', 'validEndDate': None,
            'DATE_2024-06-30': 42, 'DATE_2025-06-30': 99}
        metadata = NS(indicator_name='Indicator', applicable_dates=['2024-06-30', '2025-06-30'],
                      applicable_spatial_units=[NS(spatial_unit_id='s', spatial_unit_name='Spatial')])
        for private in (False, True):
            controller = dm.IndicatorsApi if private else dm.IndicatorsPublicApi
            metadata_method = 'get_indicator_by_id' if private else 'get_public_indicator_by_id'
            data_method = ('get_indicator_by_spatial_unit_id_and_id_without_preload_content' if private
                           else 'get_public_indicator_by_spatial_unit_id_and_id_without_preload_content')
            for cls in (SingleExport, MultipleExport, SpatialUnitExport):
                for date, value in (('2024-06-30', 42), ('2025-06-30', 99)):
                    with self.subTest(private=private, process=cls.__name__, date=date), tempfile.TemporaryDirectory() as directory, \
                         patch.object(controller, metadata_method, return_value=metadata), \
                         patch.object(controller, data_method, return_value=NS(data=json.dumps(data).encode())) as reader:
                        indicator = {'indicator_id': 'i', 'spatial_unit_ids': ['s'],
                            'target_time': {'mode': 'SINGLE', 'include_dates': [date]}, 'download_format': ['CSV', 'GEOPACKAGE']}
                        if cls is SingleExport:
                            inputs = {'single_export': {'crs': 'EPSG:4326', 'indicators': [indicator], 'georessources': []}}
                        elif cls is MultipleExport:
                            inputs = {'multiple_export': {'crs': 'EPSG:4326', 'indicators': [indicator]}}
                        else:
                            inputs = {'spatial_unit': {'crs': 'EPSG:4326', 'spatial_unit_id': 's', 'indicators': [indicator],
                                                       'download_format': ['CSV', 'GEOPACKAGE']}}
                        client = dm.ApiClient(dm.Configuration(host='http://test.invalid', access_token='test-only' if private else None))
                        cls.run.fn(KommonitorProcessConfig('xy', inputs, '', ''), logging.getLogger('test'), client, directory)
                        reader.assert_called_once_with('i', 's')
                        for file in Path(directory).glob('*.gpkg'):
                            frame = gpd.read_file(file)
                            self.assertEqual(frame.crs.to_epsg(), 4326)
                            self.assertEqual(list(frame['ID']), ['Y'])
                            self.assertAlmostEqual(frame.geometry.iloc[0].x, 7.21)
                            self.assertEqual(list(frame['DATE_' + date]), [value])
                            self.assertEqual([col for col in frame if col.startswith('DATE_')], ['DATE_' + date])

    def test_colliding_georesource_names_keep_both_csvs_in_zip(self):
        names = {'west': 'Bevölkerung 2024', 'east': 'Bevolkerung_2024'}
        inputs = {'single_export': {'crs': 'EPSG:4326', 'indicators': [], 'georessources': [
            {'georessource_id': key, 'target_time': {'mode': 'ALL'}, 'download_format': ['CSV']}
            for key in names]}}
        client = dm.ApiClient(dm.Configuration(access_token='test-only'))
        with tempfile.TemporaryDirectory() as root, \
             patch.object(dm.GeoresourcesApi, 'get_georesource_by_id',
                          side_effect=lambda key: NS(dataset_name=names[key])), \
             patch.object(dm.GeoresourcesApi, 'get_all_georesource_features_by_id_without_preload_content',
                          side_effect=lambda key: NS(data=json.dumps(features([key])).encode())):
            directory = Path(root) / 'export_data'
            directory.mkdir()
            SingleExport.run.fn(KommonitorProcessConfig('collision', inputs, '', ''),
                                logging.getLogger('export-test'), client, str(directory))
            with zipfile.ZipFile(shutil.make_archive(str(directory), 'zip', directory)) as archive:
                self.assertEqual(len(archive.namelist()), 2)
                self.assertIn('Bevolkerung_2024.csv', archive.namelist())
                ids = []
                for name in archive.namelist():
                    self.assertTrue(name.endswith('.csv'))
                    with archive.open(name) as stream:
                        ids.extend(pd.read_csv(stream)['ID'])
                self.assertCountEqual(ids, names.keys())

    def test_georesource_valid_lifespan_can_select_empty_regular_files(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(dm.GeoresourcesApi, 'get_georesource_by_id', return_value=NS(dataset_name='Geo')), \
             patch.object(dm.GeoresourcesApi, 'get_all_georesource_features_by_id_without_preload_content',
                          return_value=NS(data=json.dumps(features(['Y'])).encode())):
            inputs = {'single_export': {'crs': 'EPSG:4326', 'indicators': [], 'georessources': [
                {'georessource_id': 'g', 'target_time': {'mode': 'SINGLE', 'include_dates': ['1999-01-01']},
                 'download_format': ['CSV', 'EXCEL', 'GEOJSON', 'GEOPACKAGE', 'SHAPE']}]}}
            client = dm.ApiClient(dm.Configuration(host='http://test.invalid', access_token='test-only'))
            SingleExport.run.fn(KommonitorProcessConfig('empty-time', inputs, '', ''), logging.getLogger('test'), client, directory)
            self.assertTrue(pd.read_csv(Path(directory) / 'Geo.csv').empty)
            self.assertTrue(pd.read_excel(Path(directory) / 'Geo.xlsx').empty)
            self.assertTrue(gpd.read_file(Path(directory) / 'Geo.gpkg').empty)
            self.assertTrue(gpd.read_file(Path(directory) / 'Geo/Geo.shp').empty)
            self.assertEqual(json.loads((Path(directory) / 'Geo.geojson').read_text())['features'], [])

    def test_indicator_all_and_interval_modes_and_invalid_input(self):
        from processor.process.pykmhelper import IndicatorExport, TargetTime
        raw = NS(data=json.dumps(features(['X'])).encode())
        metadata = NS(indicator_name='Indicator', applicable_dates=['2020-01-01', '2021-01-01'],
                      applicable_spatial_units=[NS(spatial_unit_id='s', spatial_unit_name='Spatial')])
        client = dm.ApiClient(dm.Configuration(access_token='test-only'))
        with patch.object(dm.IndicatorsApi, 'get_indicator_by_id', return_value=metadata), \
             patch.object(dm.IndicatorsApi, 'get_indicator_by_spatial_unit_id_and_id_without_preload_content', return_value=raw):
            for mode, expected in ((TargetTime('ALL'), ['DATE_2020-01-01', 'DATE_2021-01-01']),
                                   (TargetTime('START_END', start_date='2021-01-01', end_date='2021-12-31'), ['DATE_2021-01-01'])):
                export = IndicatorExport('i', ['s'], mode, ['CSV'])
                export.add_geodataframes(dm.IndicatorsApi(client))
                export.filter_target_times()
                self.assertEqual([col for col in export.spatial_unit_gdfs['s'] if col.startswith('DATE_')], expected)
        for cls in (SingleExport, MultipleExport, SpatialUnitExport):
            with self.subTest(invalid=cls.__name__), tempfile.TemporaryDirectory() as directory:
                with self.assertRaises(RuntimeError):
                    cls.run.fn(KommonitorProcessConfig('invalid', {}, '', ''), logging.getLogger('test'), client, directory)
                self.assertEqual(list(Path(directory).iterdir()), [])


if __name__ == '__main__':
    unittest.main()
