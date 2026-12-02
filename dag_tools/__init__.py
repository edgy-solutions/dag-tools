from typing import TYPE_CHECKING
import importlib

if TYPE_CHECKING:
    from dag_tools.components.airbyte import AirbyteComponent
    from dag_tools.components.dlt_pipeline import DltPipelineComponent
    from dag_tools.components.dbt_project import CustomDbtProjectComponent
    from dag_tools.components.contract_mapping import ContractMappingComponent
    from dag_tools.components.datahub_lineage import DatahubLineageComponent
    from dag_tools.components.connections import ConnectionsComponent
    from dag_tools.components.databricks_task import DatabricksTaskComponent
    from dag_tools.components.document_tables import DocumentTablesComponent
    from dag_tools.components.otel_api_sync import OtelApiSyncComponent
    from dag_tools.components.read_audit import ReadAuditComponent
    from dag_tools.components.tagged_warehouse import TaggedWarehouseComponent
    from dag_tools.components.warehouse_source import WarehouseSourceComponent
    from dag_tools.components.restate_api_sync import RestateApiSyncComponent
    from dag_tools.components.restate_dlt_sync import RestateDltSyncComponent
    from dag_tools.components.s3_sensor import S3ToArrowComponent, S3SensorComponent, S3ToFileComponent

_module_lookup = {
    "AirbyteComponent": "dag_tools.components.airbyte.component",
    "DltPipelineComponent": "dag_tools.components.dlt_pipeline.component",
    "CustomDbtProjectComponent": "dag_tools.components.dbt_project.component",
    "ContractMappingComponent": "dag_tools.components.contract_mapping.component",
    "ClassificationPropagationComponent": "dag_tools.components.classification_propagation.component",
    "DatahubLineageComponent": "dag_tools.components.datahub_lineage.component",
    "ConnectionsComponent": "dag_tools.components.connections.component",
    "DatabricksTaskComponent": "dag_tools.components.databricks_task.component",
    "DocumentTablesComponent": "dag_tools.components.document_tables.component",
    "OtelApiSyncComponent": "dag_tools.components.otel_api_sync.component",
    "ReadAuditComponent": "dag_tools.components.read_audit.component",
    "RestateApiSyncComponent": "dag_tools.components.restate_api_sync.component",
    "RestateDltSyncComponent": "dag_tools.components.restate_dlt_sync.component",
    "S3ToArrowComponent": "dag_tools.components.s3_sensor.arrow_component",
    "S3SensorComponent": "dag_tools.components.s3_sensor.sensor_component",
    "S3ToFileComponent": "dag_tools.components.s3_sensor.file_component",
    "TaggedWarehouseComponent": "dag_tools.components.tagged_warehouse.component",
    "WarehouseSourceComponent": "dag_tools.components.warehouse_source.component",
}

__all__ = list(_module_lookup.keys())

def __getattr__(name: str):
    if name in _module_lookup:
        module = importlib.import_module(_module_lookup[name])
        return getattr(module, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
