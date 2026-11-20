import abc
import logging
import os
import shutil

from openapi_client import ApiClient
from prefect import task, Task, runtime
from prefect.cache_policies import NO_CACHE
from pydantic.v1 import NoneIsAllowedError
from pygeoapi_prefect import schemas
from pygeoapi_prefect.process.base import BasePrefectProcessor

from .base import KommonitorProcessConfig, setup_logging, format_inputs, data_management_client, store_output_as_file, \
    close_logging, PROCESSES_API_URL
try:
    from ..access import validate_binding, write_manifest, PREFIX, ProcessingAccessPolicy, job_directory
except ImportError:
    from access import validate_binding, write_manifest, PREFIX, ProcessingAccessPolicy, job_directory

PROCESS_RESULTS_DIR = os.getenv('PROCESS_RESULTS_DIR', "/tmp")

def create_response(server_url: str, job_id: str, flow_id: str) -> dict:
    return {
        "status": "successful",
        "file": {
            "href": f"{server_url}/exports/{job_id}",
            "rel": "enclosure",
            "type": "application/octet-stream",
            "title": f"{flow_id}/export_data.zip"
        }}

def create_error_response(e: Exception) -> dict:
    return {
        "status": "failed",
        "error": str(e)
    }

class ExportProcess(BasePrefectProcessor):
    def __init__(self, processor_def: dict):
        super().__init__(processor_def)

    @property
    def process_description(self) -> schemas.ProcessDescription:
        description = self.detailed_process_description
        return description

    @property
    @abc.abstractmethod
    def detailed_process_description(self) -> schemas.ProcessDescription:
        ...

    @staticmethod
    def execute_process_flow(
            run: Task,
            job_id: str,
            execution_request: schemas.ExecuteRequest
    ) -> dict:
        ## Setup
        binding = validate_binding(execution_request, verify_code=True)
        effective_job_id = job_id or str(runtime.flow_run.id)
        flow_id = runtime.flow_run.name
        if flow_id != PREFIX + effective_job_id:
            raise PermissionError('Flow and job identity differ')
        logger, handler = setup_logging(flow_id)
        try:
            manifest = job_directory(effective_job_id) / '.access.json'
            if manifest.is_symlink():
                raise PermissionError('Invalid result manifest')
            manifest.unlink(missing_ok=True)
            archive = job_directory(effective_job_id) / 'export_data.zip'
            if archive.is_symlink():
                raise PermissionError('Invalid result archive')
            archive.unlink(missing_ok=True)
            logger.info('Export execution started')
            inputs = format_inputs(execution_request)
            config = KommonitorProcessConfig(flow_id, inputs, f"{flow_id}/output-result.txt", PROCESSES_API_URL)

            export_dir = str(job_directory(effective_job_id) / 'export_data')
            if os.path.islink(export_dir):
                raise PermissionError('Invalid export directory')
            if os.path.isdir(export_dir):
                shutil.rmtree(export_dir)
            if not os.path.isdir(export_dir):
                os.mkdir(export_dir)

            dmc = data_management_client(logger, execution_request, binding['mode'] == 'private')
            execution = run(config=config, logger=logger, data_management_client=dmc, export_dir=export_dir)
            if isinstance(execution, dict) and execution.get('status') == 'failed':
                raise RuntimeError('Export execution failed')
            output = create_response(config.server_url, effective_job_id, flow_id)
            if binding['mode'] == 'private':
                output['userId'] = binding['owner']
            ProcessingAccessPolicy().revalidate({'reads': dmc.reads}, binding)
            shutil.make_archive(export_dir, "zip", export_dir)
            shutil.rmtree(export_dir)
            result = store_output_as_file(flow_id, output, logger)
            write_manifest(effective_job_id, binding, dmc, {
                'export_data.zip': 'application/zip', f'result-{flow_id}.json': 'application/json'})
            return result
        except Exception as error:
            logger.error('Export execution failed (%s)', type(error).__name__)
            raise RuntimeError('Export execution failed') from None
        finally:
            close_logging(logger, handler)

    @staticmethod
    @task(cache_policy=NO_CACHE)
    @abc.abstractmethod
    def run(self,
            config: KommonitorProcessConfig,
            logger: logging.Logger,
            dmc: ApiClient,) -> dict[str, str] | None:
        ...
