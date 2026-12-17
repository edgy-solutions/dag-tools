"""The DataHub plugin calls the lineage component makes still exist.

``DatahubLineageComponent`` leans on five pieces of ``acryl-datahub-dagster-plugin``.
The ``datahub`` extra allows a wide range of plugin releases, so this pins the
names where the component imports them and the parameters it passes, on every
release the extra allows. Skipped when the plugin is not installed.
"""
import inspect

import pytest

pytest.importorskip("datahub_dagster_plugin")

from datahub_dagster_plugin.client import dagster_generator as _gen  # noqa: E402
from datahub_dagster_plugin.sensors import datahub_sensors as _sensors  # noqa: E402


def _params(fn) -> set:
    return set(inspect.signature(fn).parameters)


def test_make_datahub_sensor_takes_what_the_component_passes():
    # sensor_kwargs: config, default_status, and the optional name / minimum_interval_seconds
    params = _params(_sensors.make_datahub_sensor)
    assert {"config", "default_status", "name", "minimum_interval_seconds"} <= params


def test_emit_asset_takes_what_the_component_passes():
    # Called as emit_asset(graph, key, description, properties, downstreams=, upstreams=, schema=, materialize_dependencies=)
    params = _params(_gen.DagsterGenerator.emit_asset)
    assert {
        "graph", "asset_key", "description", "properties",
        "downstreams", "upstreams", "schema", "materialize_dependencies",
    } <= params


def test_dataset_urn_from_asset_takes_one_positional_key():
    # The component passes the asset key path positionally; the parameter's
    # name differs between releases (``asset_key`` here), so only the shape is held.
    params = list(inspect.signature(_gen.DagsterGenerator.dataset_urn_from_asset).parameters)
    assert params[0] == "self" and len(params) >= 2


def test_convert_table_schema_to_schema_metadata_takes_what_the_component_passes():
    params = _params(_gen.DagsterGenerator.convert_table_schema_to_schema_metadata)
    assert {"table_schema", "parent_urn"} <= params


def test_dataset_lineage_takes_inputs_and_outputs():
    lin = _gen.DatasetLineage(inputs=set(), outputs=set())
    assert lin.inputs == set() and lin.outputs == set()


def test_the_component_imports_resolve_to_the_same_objects():
    from dag_tools.components.datahub_lineage import component as c

    assert c.DatasetLineage is _gen.DatasetLineage
    assert c.DagsterGenerator is _gen.DagsterGenerator
    assert c._make_datahub_sensor is _sensors.make_datahub_sensor
