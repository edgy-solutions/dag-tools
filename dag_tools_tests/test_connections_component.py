"""`ConnectionsComponent`: each resource it builds equals the hand-written one."""
from __future__ import annotations

from typing import Any, Dict, Optional

import dagster as dg
import pytest
from dagster.components import ComponentLoadContext
from dagster.components.resolved.context import ResolutionContext

import dag_tools
from dag_tools.components.connections import ConnectionsComponent
from dag_tools.io_managers.arrow import ConfigurableArrowIOManager
from dag_tools.io_managers.delta import ConfigurableDeltaIOManager
from dag_tools.io_managers.sql import ConfigurableSQLIOManager
from dag_tools.utils.env import update_from_env

HAS_LOAD_COMPONENT = hasattr(ComponentLoadContext, "load_component")

CONNECTIONS = """
connections:
  pg:
    protocol: postgresql
    host: {env: T_PG_HOST}
    port: 5432
    database: warehouse
    username: {env: T_PG_USER}
    password: {env: T_PG_PASSWORD}
  store:
    protocol: s3
    endpoint_url: {env: T_S3_ENDPOINT}
    access_key_id: {env: T_S3_KEY}
    secret_access_key: {env: T_S3_SECRET}
    allow_http: true
"""

RESOURCES = """
resources:
  staging_io_manager: {class: sql, connection: pg, schema: staging}
  staging_append_io_manager: {class: sql, connection: pg, schema: staging, write_style: append}
  lake_io_manager: {class: delta, connection: store, uri_base: "s3://lake/delta"}
  arrow_io_manager: {class: arrow, connection: store, uri_base: "s3://lake/arrow"}
  cached_io_manager:
    class: arrow
    connection: store
    uri_base: "s3://lake/arrow"
    fs: {fsspec.s3: {cache_storage: /tmp/cache}}
"""

COMMON = {
    "access_key_id": {"env": "T_S3_KEY"},
    "secret_access_key": {"env": "T_S3_SECRET"},
    "end_point": {"env": "T_S3_ENDPOINT"},
    "allow_http": True,
}
SQL_CONFIG = {
    "protocol": "postgresql",
    "host": {"env": "T_PG_HOST"},
    "port": 5432,
    "database": "warehouse",
    "schema": "staging",
    "username": {"env": "T_PG_USER"},
    "password": {"env": "T_PG_PASSWORD"},
}


@pytest.fixture(autouse=True)
def unset_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("T_PG_HOST", "T_PG_USER", "T_PG_PASSWORD", "T_S3_ENDPOINT", "T_S3_KEY", "T_S3_SECRET"):
        monkeypatch.delenv(name, raising=False)


def build(yaml: str) -> Dict[str, Any]:
    component = ConnectionsComponent.resolve_from_yaml(yaml)
    return dict(component.build_defs(None).resources or {})


def same(built: Any, expected: Any) -> None:
    assert type(built) is type(expected)
    assert built.model_dump() == expected.model_dump()


def test_sql_equals_the_hand_written_one() -> None:
    built = build(CONNECTIONS + RESOURCES)["staging_io_manager"]
    same(built, ConfigurableSQLIOManager.configure(update_from_env({"config": SQL_CONFIG})))


def test_sql_append_equals_the_hand_written_one() -> None:
    base = ConfigurableSQLIOManager.configure(update_from_env({"config": SQL_CONFIG}))
    expected = ConfigurableSQLIOManager(config=base.config.model_copy(update={"write_style": "append"}))
    same(build(CONNECTIONS + RESOURCES)["staging_append_io_manager"], expected)


def test_arrow_equals_the_hand_written_one() -> None:
    resources = build(CONNECTIONS + RESOURCES)
    expected = ConfigurableArrowIOManager.configure(
        update_from_env({"fs": {"s3": {"common": COMMON}}, "uri_base": "s3://lake/arrow"})
    )
    same(resources["arrow_io_manager"], expected)
    cached = ConfigurableArrowIOManager.configure(
        update_from_env(
            {"fs": {"fsspec.s3": {"common": COMMON, "cache_storage": "/tmp/cache"}}, "uri_base": "s3://lake/arrow"}
        )
    )
    same(resources["cached_io_manager"], cached)


def test_delta_equals_the_hand_written_one() -> None:
    expected = ConfigurableDeltaIOManager.configure(
        update_from_env({"fs": {"s3": {"common": COMMON}}, "uri_base": "s3://lake/delta"})
    )
    same(build(CONNECTIONS + RESOURCES)["lake_io_manager"], expected)


class FlatResource(dg.ConfigurableResource):
    account: str
    user: str
    password: str
    database: str
    role: str
    warehouse: str


def test_a_flat_class_takes_the_connection_under_its_own_names() -> None:
    resources = build(
        """
connections:
  dw:
    protocol: snowflake
    host: {env: T_PG_HOST}
    username: {env: T_PG_USER}
    password: {env: T_PG_PASSWORD}
    database: warehouse
resources:
  dw_resource:
    class: dag_tools_tests.test_connections_component.FlatResource
    connection: dw
    role: reader
    warehouse: small
"""
    )
    expected = FlatResource.model_validate(
        {
            "account": dg.EnvVar("T_PG_HOST"),
            "user": dg.EnvVar("T_PG_USER"),
            "password": dg.EnvVar("T_PG_PASSWORD"),
            "database": "warehouse",
            "role": "reader",
            "warehouse": "small",
        }
    )
    same(resources["dw_resource"], expected)


def test_the_environment_is_read_at_use_not_at_load() -> None:
    resources = build(CONNECTIONS + RESOURCES)
    config = resources["staging_io_manager"].config
    assert isinstance(config.host, dg.EnvVar) and config.host.env_var_name == "T_PG_HOST"
    common = resources["arrow_io_manager"].fs.common
    assert isinstance(common.access_key_id, dg.EnvVar)
    assert isinstance(common.end_point, dg.EnvVar)


def test_the_accessor_gives_env_vars() -> None:
    component = ConnectionsComponent.resolve_from_yaml(CONNECTIONS)
    settings = component.connection_settings("pg")
    assert isinstance(settings["host"], dg.EnvVar)
    assert settings["port"] == 5432


def test_strings_stay_strings_and_numbers_stay_numbers() -> None:
    component = ConnectionsComponent.resolve_from_yaml(
        """
connections:
  pg: {protocol: postgresql, host: db, port: 5432, database: warehouse, username: u, password: "0123"}
resources:
  io: {class: sql, connection: pg}
"""
    )
    settings = component.connection_settings("pg")
    assert settings["password"] == "0123" and settings["port"] == 5432 and isinstance(settings["port"], int)
    config = component.build_defs(None).resources["io"].config  # type: ignore[index]
    assert config.password == "0123" and config.port == 5432


def refusal(yaml: str, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        build(yaml)


def test_refusals_name_the_entry() -> None:
    refusal(
        CONNECTIONS + "resources:\n  io: {class: sql, connection: nope}\n",
        r"resources\.io: unknown connection 'nope'; available: \['pg', 'store'\]",
    )
    refusal(
        CONNECTIONS + "resources:\n  io: {class: sql, connection: pg, colour: red}\n",
        r"resources\.io: 'colour' is not a setting of SQLConfig; it has \[",
    )
    refusal(
        CONNECTIONS + "resources:\n  io: {class: parquet, connection: pg}\n",
        r"resources\.io: class 'parquet' is not a known alias",
    )
    refusal(
        CONNECTIONS + "resources:\n  io: {class: no_such_module.Thing, connection: pg}\n",
        r"resources\.io: class 'no_such_module.Thing' cannot be imported",
    )
    refusal(
        CONNECTIONS + "resources:\n  io: {class: dag_tools.utils.env.Missing, connection: pg}\n",
        r"resources\.io: class 'dag_tools.utils.env.Missing' cannot be imported",
    )
    refusal(
        CONNECTIONS + "resources:\n  io: {class: dag_tools.utils.env.update_from_env, connection: pg}\n",
        r"resources\.io: class .* is not a Dagster resource class",
    )
    with pytest.raises(ValueError, match="needs `connections` or `resources`"):
        ConnectionsComponent().build_defs(None)
    with pytest.raises(ValueError, match="unknown connection 'x'"):
        ConnectionsComponent.resolve_from_yaml(CONNECTIONS).connection_settings("x")


def test_the_component_is_exported() -> None:
    assert dag_tools.ConnectionsComponent is ConnectionsComponent


CROSS_FILE = {
    "type": "dag_tools.components.connections.component.ConnectionsComponent",
}


@pytest.mark.skipif(not HAS_LOAD_COMPONENT, reason="needs Dagster 1.12.3 or newer")
def test_a_connection_in_another_file() -> None:
    from dagster.components.testing import create_defs_folder_sandbox

    with create_defs_folder_sandbox() as sandbox:
        sandbox.scaffold_component(
            ConnectionsComponent,
            defs_path="connections",
            defs_yaml_contents={
                **CROSS_FILE,
                "attributes": {
                    "connections": {
                        "pg": {
                            "protocol": "postgresql",
                            "host": {"env": "T_PG_HOST"},
                            "port": 5432,
                            "database": "warehouse",
                            "username": {"env": "T_PG_USER"},
                            "password": {"env": "T_PG_PASSWORD"},
                        }
                    }
                },
            },
        )
        sandbox.scaffold_component(
            ConnectionsComponent,
            defs_path="uses",
            defs_yaml_contents={
                **CROSS_FILE,
                "attributes": {
                    "resources": {
                        "staging_io_manager": {
                            "class": "sql",
                            "connection": {"component": "connections", "name": "pg"},
                            "schema": "staging",
                        },
                        "bad_io_manager": {
                            "class": "sql",
                            "connection": {"component": "connections", "name": "nope"},
                        },
                    }
                },
            },
        )
        with pytest.raises(Exception) as refused:
            with sandbox.load_component_and_build_defs(defs_path=sandbox.defs_folder_path / "uses"):
                pass
        cause: Optional[BaseException] = refused.value
        while cause is not None and "unknown connection 'nope'" not in str(cause):
            cause = cause.__cause__ or cause.__context__
        assert cause is not None and "resources.bad_io_manager" in str(cause)
        defs_path = sandbox.defs_folder_path / "uses" / "defs.yaml"
        import yaml

        body = yaml.safe_load(defs_path.read_text())
        del body["attributes"]["resources"]["bad_io_manager"]
        defs_path.write_text(yaml.safe_dump(body))
        with sandbox.load_component_and_build_defs(defs_path=sandbox.defs_folder_path / "uses") as (_, defs):
            built = defs.resources["staging_io_manager"]  # type: ignore[index]
        same(built, ConfigurableSQLIOManager.configure(update_from_env({"config": SQL_CONFIG})))


class _NoLoadComponent:
    """A load context of a Dagster that has no `load_component`."""


def test_another_file_is_refused_by_name_where_dagster_cannot_load_it() -> None:
    component = ConnectionsComponent.resolve_from_yaml(
        "resources:\n  io: {class: sql, connection: {component: connections, name: pg}}\n"
    )
    with pytest.raises(ValueError, match=rf"resources\.io: .*Dagster 1.12.3 or newer; Dagster {dg.__version__} is installed"):
        component.build_defs(_NoLoadComponent())  # type: ignore[arg-type]


# resources that are not databases ------------------------------------------------------------

def test_a_third_party_class_needs_no_connection() -> None:
    from dagster_aws.s3 import S3Resource

    resources = build(
        """
resources:
  api_store:
    class: dagster_aws.s3.S3Resource
    region_name: eu-west-1
    aws_access_key_id: {env: T_S3_KEY}
"""
    )
    same(resources["api_store"], S3Resource.model_validate(
        {"region_name": "eu-west-1", "aws_access_key_id": dg.EnvVar("T_S3_KEY")}
    ))


def test_an_object_store_connection_fills_a_third_party_resource() -> None:
    from dagster_aws.s3 import S3Resource

    resources = build(
        """
connections:
  store:
    protocol: s3
    endpoint_url: {env: T_S3_ENDPOINT}
    region: eu-west-1
resources:
  object_store: {class: dagster_aws.s3.S3Resource, connection: store}
"""
    )
    same(resources["object_store"], S3Resource.model_validate(
        {"endpoint_url": dg.EnvVar("T_S3_ENDPOINT"), "region_name": "eu-west-1"}
    ))
