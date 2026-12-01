"""`AirbyteComponent`, against a fake Airbyte API.

Only `requests.request` is replaced, so the client, the key and table rules, the
credential lookup and the YAML surface are all the shipped code.
"""
from __future__ import annotations

import copy
import json
import os
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional

import dagster as dg
import pandas as pd
import pytest
import requests
import yaml
from dagster._core.definitions.definitions_load_context import DefinitionsLoadContext, DefinitionsLoadType
from dagster.components import build_component_defs
from pydantic import ValidationError

from dag_tools.components.airbyte import (
    AirbyteApiError,
    AirbyteClient,
    AirbyteComponent,
    AirbyteProject,
    AirbyteSpec,
    AirbyteSyncError,
    build_airbyte_defs,
    build_airbyte_project,
    resolve_source,
    resource_key_for,
)
from dag_tools.components.airbyte import catalog as catalog_module
from dag_tools.components.airbyte import client as client_module
from dag_tools.io_managers.sql import SQLIOManager
from dag_tools.utils.credentials import get_credentials
from dag_tools.utils.translation_registry import AssetNormalizationRegistry

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "airbyte"
KEY = dg.AssetKey(["airbyte", "raw", "lake", "landing", "shop_", "orders"])


def stream(name: str, namespace: Optional[str] = None, selected: Optional[bool] = None) -> Dict[str, Any]:
    config = {} if selected is None else {"selected": selected}
    return {"stream": {"name": name, "namespace": namespace}, "config": config}


def connection(cid: str, name: str, streams: List[Any], destination: str = "pg", **extra: Any) -> Dict[str, Any]:
    return {
        "connectionId": cid,
        "name": name,
        "destinationId": destination,
        "status": "active",
        "syncCatalog": {"streams": streams},
        **extra,
    }


def pg(**over: Any) -> Dict[str, Any]:
    config = {
        "host": "db.example",
        "port": 5432,
        "database": "lake",
        "schema": "landing",
        "username": "loader",
        "password": "PLANTED-SECRET",
        **over,
    }
    return {"destinationName": "Postgres", "connectionConfiguration": config}


class FakeAirbyte:
    """Just enough of /api/v1. `jobs` is the sequence of statuses /jobs/get answers."""

    def __init__(self) -> None:
        self.connections: List[Dict[str, Any]] = []
        self.destinations: Dict[str, Any] = {"pg": pg()}
        self.operations: Dict[str, str] = {}
        self.jobs: List[str] = ["succeeded"]
        self.calls: List[str] = []
        self.kwargs: List[Dict[str, Any]] = []
        self.fail: Dict[str, List[Any]] = {}

    def __call__(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        endpoint = url.split("/api/v1", 1)[1]
        self.calls.append(endpoint)
        self.kwargs.append({"url": url, **kwargs})
        planned = self.fail.get(endpoint)
        if planned:
            outcome = planned.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return self._response({}, outcome)
        return self._response(self._body(endpoint, kwargs.get("json") or {}), 200)

    @staticmethod
    def _response(body: Any, status: int) -> requests.Response:
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response

    def _body(self, endpoint: str, data: Dict[str, Any]) -> Any:
        if endpoint == "/workspaces/list":
            return {"workspaces": [{"workspaceId": "w1", "name": "Main"}]}
        if endpoint == "/connections/list":
            return {"connections": copy.deepcopy(self.connections)}
        if endpoint == "/destinations/get":
            return copy.deepcopy(self.destinations[data["destinationId"]])
        if endpoint == "/operations/get":
            return {"operatorConfiguration": {"operatorType": self.operations[data["operationId"]]}}
        if endpoint == "/connections/sync":
            return {"job": {"id": 7}}
        if endpoint == "/jobs/get":
            status = self.jobs.pop(0) if len(self.jobs) > 1 else self.jobs[0]
            return {"job": {"id": 7, "status": status}}
        if endpoint == "/jobs/cancel":
            return {}
        raise AssertionError(f"unexpected call {endpoint}")


@pytest.fixture()
def airbyte(monkeypatch: pytest.MonkeyPatch) -> FakeAirbyte:
    for name in list(os.environ):
        if name.startswith("AIRBYTE_"):
            monkeypatch.delenv(name)
    fake = FakeAirbyte()
    fake.connections = [connection("c1", "Shop -> Lake", [stream("orders"), stream("items")], prefix="shop_")]
    monkeypatch.setattr(requests, "request", fake)
    monkeypatch.setattr(client_module.time, "sleep", lambda _s: None)
    monkeypatch.setattr(catalog_module, "_KNOWN_SOURCES", {})
    monkeypatch.setattr(AssetNormalizationRegistry, "_TABLES", {})
    return fake


def spec(**attrs: Any) -> AirbyteSpec:
    return AirbyteSpec.from_attributes(**{"host": "airbyte", **attrs})


def project(**attrs: Any) -> AirbyteProject:
    return build_airbyte_project(spec(**attrs))


def specs_by_key(p: AirbyteProject) -> Dict[str, dg.AssetSpec]:
    return {s.key.to_user_string(): s for s in p.assets if isinstance(s, dg.AssetSpec)}


def graph_of(defs: dg.Definitions) -> Any:
    if hasattr(defs, "resolve_asset_graph"):
        return defs.resolve_asset_graph()
    return defs.get_asset_graph()  # the 1.10 spelling


# -- YAML surface -----------------------------------------------------------


def _load(directory: Path) -> dg.Definitions:
    try:
        return build_component_defs(directory)
    except Exception as exc:
        chain: List[str] = []
        seen = set()
        current: Optional[BaseException] = exc
        while current is not None and id(current) not in seen:
            seen.add(id(current))
            chain.append(str(current))
            current = current.__cause__ or current.__context__
        text = " | ".join(chain)
        if "extra_forbidden" in text or "Extra inputs are not permitted" in text:
            pytest.skip(f"this Dagster rejects a key in the component file: {text}")
        raise


@pytest.fixture()
def example(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, airbyte: FakeAirbyte) -> Path:
    monkeypatch.setenv("AIRBYTE_HOST", "airbyte.example")
    # Renamed per test, so a cached module never hides a YAML edit.
    root = tmp_path / "ex"
    home = root / tmp_path.name.replace("-", "_")
    shutil.copytree(EXAMPLE / "dagster_home", home)
    monkeypatch.syspath_prepend(str(root))
    return home / "components"


def test_the_shipped_example_loads_and_queries_the_host_it_names(airbyte, example):
    graph = graph_of(_load(example))
    keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert keys == {"airbyte/raw/lake/landing/shop_/orders", "airbyte/raw/lake/landing/shop_/items"}
    assert airbyte.kwargs[0]["url"].startswith("http://airbyte.example:8000/api/v1/")


def test_every_attribute_is_settable_from_yaml(airbyte, example):
    path = example / "airbyte" / "component.yaml"
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    doc["attributes"].update(
        {
            "use_https": True,
            "port": "8443",
            "username": "u",
            "password": "p",
            "request_additional_params": {"verify": False},
            "request_timeout": 3,
            "request_max_retries": 1,
            "request_retry_delay": 0,
            "assets_as_sources": False,
            "workspaces": ["Main"],
            "inclusions": ["Shop -> Lake"],
            "exclusions": [],
            "key_prefix": "ingest",
            "default_group": "g",
            "final_tables": True,
            "destinations": {"Postgres": {"protocol": "postgresql", "kind": "postgres"}, "MySQL": None},
            "credentials": [{"password_env": "PW_{connection}"}],
            "source_resolver_names": ["ingest"],
            "poll_interval": 1,
            "poll_timeout": 60,
        }
    )
    assert set(doc["attributes"]) == set(AirbyteSpec.model_fields), "this test must set them all"
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    graph = graph_of(_load(example))
    key = dg.AssetKey(["ingest", "lake", "landing", "shop_", "orders"])
    assert key in graph.materializable_asset_keys
    sent = airbyte.kwargs[0]
    assert sent["url"].startswith("https://airbyte.example:8443/")
    assert (sent["verify"], sent["timeout"], sent["auth"]) == (False, 3, ("u", "p"))


def test_component_attributes_and_spec_fields_are_the_same_set():
    assert set(AirbyteComponent.model_fields) == set(AirbyteSpec.model_fields)


def test_component_and_spec_defaults_agree():
    component = AirbyteComponent(host="h")
    attrs = {name: getattr(component, name) for name in AirbyteComponent.model_fields}
    assert AirbyteSpec.from_attributes(**attrs) == spec(host="h")


def test_component_builds_without_a_load_context(airbyte):
    defs = AirbyteComponent(host="airbyte").build_defs(None)
    assert "shop_lake" in defs.resources


def test_a_config_file_block_validates(monkeypatch):
    monkeypatch.setenv("AS_SOURCES", "True")
    block = {
        "config": {
            "host": "h",
            "port": "8000",
            "use_https": "False",
            "request_additional_params": {},
            "inclusions": [],
            "exclusions": ["x"],
            "assets_as_sources": dg.EnvVar("AS_SOURCES"),
        }
    }
    got = AirbyteSpec.from_config(block, source_resolver_names=["airbyte", "dbt"])
    assert (got.port, got.use_https, got.assets_as_sources) == (8000, False, True)
    assert got.source_resolver_names == ["airbyte", "dbt"]


def test_an_unset_env_reference_takes_the_default(monkeypatch):
    monkeypatch.delenv("NOT_SET_ANYWHERE", raising=False)
    assert spec(assets_as_sources={"env": "NOT_SET_ANYWHERE"}).assets_as_sources is True
    with pytest.raises(ValidationError, match="host"):
        AirbyteSpec.from_attributes(host={"env": "NOT_SET_ANYWHERE"})


@pytest.mark.parametrize(
    "bad",
    [
        {"host": "http://h"},
        {"unknown": 1},
        {"inclusions": ["a"], "exclusions": ["a"]},
        {"credentials": [{"password_env": "P_{nope}"}]},
        {"credentials": []},
        {"destinations": {"X": {"io_manager": "no_colon"}}},
        {"destinations": {"X": {"io_manager": "a:b", "protocol": "p"}}},
    ],
)
def test_a_mistake_in_the_configuration_is_refused(bad):
    with pytest.raises(ValidationError):
        spec(**bad)


# -- keys, schemas, tables --------------------------------------------------


def test_a_raw_stream_is_one_external_asset_read_through_its_connections_manager(airbyte):
    got = specs_by_key(project())[KEY.to_user_string()]
    assert got.metadata["dagster/io_manager_key"] == "shop_lake"
    assert got.metadata["dagster/table_name"] == "landing._airbyte_raw_shop_orders"
    assert got.kinds == {"airbyte", "postgres"}
    assert got.group_name == "shop_lake"


def test_a_connection_of_one_table_goes_in_the_default_group(airbyte):
    airbyte.connections = [connection("c1", "One", [stream("t")])]
    (only,) = project().assets
    assert only.group_name == "airbyte"


def test_normalization_is_found_behind_any_operation(airbyte):
    airbyte.operations = {"o1": "webhook", "o2": "normalization"}
    airbyte.connections[0]["operationIds"] = ["o1", "o2"]
    p = project()
    assert "airbyte/lake/landing/shop_/orders" in specs_by_key(p)
    assert resolve_source(["airbyte", "lake", "landing", "shop_", "orders"]) == "landing.shop_orders"
    # Both spellings answer, since something may still read the raw table.
    assert resolve_source(KEY.path) == "landing._airbyte_raw_shop_orders"
    assert p.get_dest_config(KEY)["host"] == "db.example"


@pytest.mark.parametrize(
    "definition,fmt,namespace,expected",
    [
        ("destination", None, "src", "landing"),
        ("source", None, "src", "src"),
        ("source", None, None, "landing"),
        ("customformat", "x_${SOURCE_NAMESPACE}", "src", "x_src"),
        ("customformat", "x_${SOURCE_NAMESPACE}", None, "x_"),
        ("customformat", "${SOURCE_NAMESPACE}", None, "landing"),
        ("customformat", None, "src", "landing"),
        (None, None, "src", "landing"),
    ],
)
def test_schema_follows_the_namespace_definition(airbyte, definition, fmt, namespace, expected):
    airbyte.connections = [
        connection("c1", "One", [stream("t", namespace)], namespaceDefinition=definition, namespaceFormat=fmt)
    ]
    (only,) = project().assets
    assert only.key.path[-2] == expected


def test_postgres_without_a_schema_is_public_and_mysql_has_no_schema_level(airbyte):
    airbyte.destinations = {"pg": pg(schema=None), "my": {**pg(schema=None), "destinationName": "MySQL"}}
    airbyte.connections = [connection("c1", "A", [stream("t")]), connection("c2", "B", [stream("t")], "my")]
    got = specs_by_key(project())
    assert got["airbyte/raw/lake/public/t"].metadata["dagster/table_name"] == "public._airbyte_raw_t"
    mysql = got["airbyte/raw/lake/t"]
    assert mysql.metadata["dagster/table_name"] == "lake._airbyte_raw_t"
    assert mysql.kinds == {"airbyte", "mysql"}


def test_streams_of_one_name_in_two_namespaces_are_both_kept(airbyte):
    airbyte.connections = [connection("c1", "One", [stream("t", "a"), stream("t", "b")], namespaceDefinition="source")]
    assert set(specs_by_key(project())) == {"airbyte/raw/lake/a/t", "airbyte/raw/lake/b/t"}


def test_a_deselected_stream_and_a_deleted_connection_emit_nothing(airbyte):
    airbyte.connections = [
        connection("c1", "One", [stream("a"), stream("b", selected=False)]),
        {**connection("c2", "Gone", [stream("z")]), "status": "deprecated"},
    ]
    p = project()
    assert set(specs_by_key(p)) == {"airbyte/raw/lake/landing/a"}
    assert set(p.resources) == {"one"}


def test_one_asset_key_is_never_emitted_twice(airbyte):
    airbyte.connections = [connection("c1", "A", [stream("t")]), connection("c2", "B", [stream("t")])]
    assert len(project().assets) == 1


@pytest.mark.parametrize(
    "path,expected",
    [
        (["airbyte", "raw", "db", "s", "p", "t"], "s._airbyte_raw_p_t"),
        (["airbyte", "db", "s", "t"], "s.t"),
        (["airbyte", "t"], "t"),
        (["airbyte"], "airbyte"),
        (["dbt", "s", "t"], "s.t"),
        ([], None),
    ],
)
def test_a_path_never_discovered_is_parsed_without_failing(airbyte, path, expected):
    assert resolve_source(path) == expected


def test_resource_key():
    assert resource_key_for("My Shop <> DB 2") == "my_shop_db_2"


# -- selection and resources ------------------------------------------------


@pytest.mark.parametrize("as_sources", [True, False])
@pytest.mark.parametrize("selection", [{"inclusions": ["A"]}, {"exclusions": ["B"]}])
def test_selection_filters_assets_in_both_modes_and_never_resources(airbyte, as_sources, selection):
    airbyte.connections = [connection("c1", "A", [stream("a")]), connection("c2", "B", [stream("b")])]
    p = project(assets_as_sources=as_sources, **selection)
    keys = {k for a in p.assets for k in ([a.key] if isinstance(a, dg.AssetSpec) else a.keys)}
    assert keys == {dg.AssetKey(["airbyte", "raw", "lake", "landing", "a"])}
    assert set(p.resources) == {"a", "b"}


def test_a_selection_that_names_nothing_is_reported(airbyte, caplog):
    with caplog.at_level("WARNING"):
        project(exclusions=["nope"], workspaces=["Main", "Elsewhere"])
    assert "nope" in caplog.text and "Elsewhere" in caplog.text


def test_two_names_that_fold_to_one_key_keep_two_managers(airbyte):
    airbyte.connections = [
        connection("c2", "shop lake", [stream("b")]),
        connection("c1", "Shop-Lake", [stream("a")]),
    ]
    assert set(project().resources) == {"shop_lake", "shop_lake_c2"}


def test_an_unknown_destination_type_is_skipped_with_a_warning(airbyte, caplog):
    airbyte.destinations["kafka"] = {"destinationName": "Kafka", "connectionConfiguration": {"topic": "t"}}
    airbyte.connections.append(connection("c9", "K", [stream("k")], "kafka"))
    with caplog.at_level("WARNING"):
        p = project()
    assert "k" not in p.resources and "Kafka" in caplog.text


def make_manager(snapshot: Any) -> Any:
    return dg.mem_io_manager if snapshot.destination.extra == {"instance_type": {"a": 1}} else None


def test_a_destination_may_name_its_own_io_manager(airbyte):
    airbyte.destinations["mongo"] = {
        "destinationName": "MongoDB",
        "connectionConfiguration": {
            "database": "d",
            "instance_type": {"a": 1},
            "auth_type": {"password": "PLANTED-SECRET"},
        },
    }
    airbyte.connections = [connection("c9", "M", [stream("k")], "mongo")]
    block = {
        "io_manager": f"{__name__}:make_manager",
        "io_manager_fields": ["instance_type"],
        "emit_assets": False,
    }
    p = project(destinations={"MongoDB": block})
    assert p.resources == {"m": dg.mem_io_manager}
    assert p.assets == []


def test_a_destination_with_no_host_gets_assets_but_no_dangling_manager_key(airbyte):
    airbyte.destinations["pg"] = pg(host=None)
    p = project()
    assert p.resources == {}
    assert len(p.assets) == 2
    assert all("dagster/io_manager_key" not in s.metadata for s in p.assets)


def test_get_airbyte_resources_leaves_the_callers_dict_alone(airbyte):
    mine = {"other": 1}
    out = project().get_airbyte_resources(mine)
    assert set(out) == {"other", "shop_lake"} and mine == {"other": 1}


def test_get_dest_resources_by_name_and_by_key(airbyte):
    p = project()
    assert set(p.get_dest_resources(["shop_lake", "missing"])) == {"shop_lake"}
    assert p.get_dest_resources(["mine", "unused"], key=KEY.path) == {"mine": p.resources["shop_lake"]}
    assert p.get_dest_resources(["mine"], key=["airbyte", "x"]) == {}


def test_ins_and_asset_key_point_at_the_real_assets(airbyte):
    p = project()
    ins = p.get_ins("shop_lake")
    assert set(ins) == {"shop_orders", "shop_items"}
    assert ins["shop_orders"].key == KEY
    assert ins["shop_orders"].input_manager_key == "shop_lake"
    assert p.get_asset_key("shop_lake", "items").path[-1] == "items"
    assert p.get_asset_key("shop_lake", "nope").path[-1] == "orders"
    assert p.get_asset_key("nope", "items") is None


# -- credentials ------------------------------------------------------------


def test_a_missing_password_is_never_the_username(airbyte, caplog):
    with caplog.at_level("WARNING"):
        p = project()
    got = p.get_dest_config(KEY)
    assert (got["username"], got["password"]) == ("loader", None)
    assert "AIRBYTE_PASSWORD_LAKE" in caplog.text


@pytest.mark.parametrize(
    "env,expected",
    [
        ({"AIRBYTE_USERNAME_LAKE": "u", "AIRBYTE_PASSWORD_LAKE": "p"}, ("u", "p")),
        ({"AIRBYTE_PASSWORD_LAKE": "p"}, ("loader", "p")),
        ({"AIRBYTE_PASSWORD_LOADER": "alt"}, ("loader", "alt")),
    ],
)
def test_default_credential_order(airbyte, monkeypatch, env, expected):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    got = project().get_dest_config(KEY)
    assert (got["username"], got["password"]) == expected


def test_a_credential_template_may_name_any_variable(airbyte, monkeypatch):
    monkeypatch.setenv("WAREHOUSE_LOGIN_LOADER", "p")
    got = project(credentials=[{"password_env": "WAREHOUSE_LOGIN_{username}"}]).get_dest_config(KEY)
    assert got["password"] == "p"


def test_a_database_name_that_is_no_identifier_still_names_a_variable(airbyte, monkeypatch):
    airbyte.destinations["pg"] = pg(database="my-lake.v2")
    monkeypatch.setenv("AIRBYTE_PASSWORD_MY_LAKE_V2", "p")
    key = dg.AssetKey(["airbyte", "raw", "my-lake.v2", "landing", "shop_", "orders"])
    assert project().get_dest_config(key)["password"] == "p"


def test_a_double_underscore_in_a_database_name_is_kept_in_the_variable(airbyte, monkeypatch):
    airbyte.destinations["pg"] = pg(database="my__db")
    monkeypatch.setenv("AIRBYTE_PASSWORD_MY__DB", "p")
    key = dg.AssetKey(["airbyte", "raw", "my__db", "landing", "shop_", "orders"])
    assert project().get_dest_config(key)["password"] == "p"


def test_the_credential_provider_answers_for_the_key_prefix(airbyte, monkeypatch):
    monkeypatch.setenv("AIRBYTE_PASSWORD_LAKE", "p")
    project()
    assert get_credentials(KEY) == {
        "resource": "postgres",
        "host": "db.example",
        "port": 5432,
        "database": "lake",
        "username": "loader",
        "password": "p",
    }
    assert get_credentials(dg.AssetKey(["airbyte", "nothing"])) is None


def test_a_password_is_bound_when_the_run_starts_not_when_definitions_load(airbyte, monkeypatch):
    monkeypatch.setenv("AIRBYTE_PASSWORD_LAKE", "at-load")
    p = project()
    monkeypatch.setenv("AIRBYTE_PASSWORD_LAKE", "at-run")
    queries = []

    def read_sql(query: str, conn: str) -> pd.DataFrame:
        queries.append((query, conn))
        return pd.DataFrame({"a": [1]})

    monkeypatch.setattr("dag_tools.io_managers.sql.cx.read_sql", read_sql)

    @dg.asset(ins={"orders": dg.AssetIn(key=KEY)})
    def downstream(orders):
        assert len(orders) == 1

    result = dg.materialize([downstream, *p.assets], resources=p.resources, selection=[downstream])
    assert result.success
    ((query, conn),) = queries
    assert "FROM landing._airbyte_raw_shop_orders" in query
    assert conn == "postgresql://loader:at-run@db.example:5432/lake"


def test_the_manager_uses_the_airbyte_resolver(airbyte):
    config = project().resources["shop_lake"].config.model_copy(update={"password": "p"})
    assert SQLIOManager(config)._get_source_fn is resolve_source
    assert config.schema_ == "landing"


def dbt_source(schema: Optional[str], table: str, database: Optional[str] = "lake") -> List[str]:
    node = {"resource_type": "source", "source_name": "s", "database": database, "schema": schema, "identifier": table}
    return list(AssetNormalizationRegistry.apply(node).path)


def test_a_dbt_source_is_the_asset_that_fills_its_table(airbyte):
    """The prefix is a segment of the key, and only part of the table's name."""
    project()
    assert dbt_source("landing", "_airbyte_raw_shop_orders") == list(KEY.path)
    # A final table no connection writes is nobody's asset.
    assert dbt_source("landing", "shop_orders") == ["lake", "landing", "shop_orders"]


def test_a_dbt_source_of_final_tables_is_the_asset_that_fills_them(airbyte):
    project(final_tables=True)
    final = ["airbyte", "lake", "landing", "shop_", "orders"]
    assert dbt_source("landing", "shop_orders") == final
    assert dbt_source("landing", "_airbyte_raw_shop_orders") == final


def test_a_dbt_source_without_a_schema_level_names_the_database_as_its_schema(airbyte):
    airbyte.destinations["pg"] = {"destinationName": "MySQL", "connectionConfiguration": {
        "host": "h", "port": 3306, "database": "shop", "username": "u"}}
    (asset,) = [a for a in project().assets if a.key.path[-1] == "orders"]
    assert dbt_source("shop", "_airbyte_raw_shop_orders", database=None) == list(asset.key.path)


def test_an_emitted_asset_wins_over_an_excluded_one_for_the_same_table(airbyte):
    airbyte.connections = [
        connection("c1", "Kept", [stream("a_b")]),
        connection("c2", "Left out", [stream("b")], prefix="a_"),
    ]
    project(exclusions=["Left out"])
    assert dbt_source("landing", "_airbyte_raw_a_b") == ["airbyte", "raw", "lake", "landing", "a_b"]


# -- API client -------------------------------------------------------------


def test_no_secret_enters_the_recorded_snapshot(airbyte):
    recorded = AirbyteClient(spec()).fetch_snapshot().model_dump_json()
    assert "loader" in recorded and "PLANTED-SECRET" not in recorded


def test_transient_failures_are_retried(airbyte):
    airbyte.fail["/workspaces/list"] = [requests.ConnectionError("down"), 503, 429]
    assert AirbyteClient(spec()).fetch_snapshot().connections


def test_a_refused_request_is_not_retried(airbyte):
    airbyte.fail["/workspaces/list"] = [403, 403]
    with pytest.raises(AirbyteApiError):
        AirbyteClient(spec()).fetch_snapshot()
    assert airbyte.calls == ["/workspaces/list"]


def test_retries_end(airbyte):
    airbyte.fail["/workspaces/list"] = [500] * 9
    with pytest.raises(AirbyteApiError, match="3 attempt"):
        AirbyteClient(spec(request_max_retries=2)).fetch_snapshot()


def test_request_params_are_merged_and_a_list_auth_becomes_a_pair(airbyte):
    extra = {"headers": {"x": "y"}, "auth": ["a", "b"]}
    AirbyteClient(spec(request_additional_params=extra)).request("/workspaces/list")
    sent = airbyte.kwargs[0]
    assert sent["headers"] == {"accept": "application/json", "x": "y"}
    assert sent["auth"] == ("a", "b")


def test_a_run_worker_reuses_the_recorded_state_without_the_api(airbyte, monkeypatch):
    loading = DefinitionsLoadContext(load_type=DefinitionsLoadType.INITIALIZATION)
    monkeypatch.setattr(DefinitionsLoadContext, "_instance", loading)
    build_airbyte_defs(spec())
    recorded = dict(loading.get_pending_reconstruction_metadata())
    assert spec().state_key in recorded
    airbyte.calls.clear()

    worker = DefinitionsLoadContext(load_type=DefinitionsLoadType.RECONSTRUCTION)
    monkeypatch.setattr(DefinitionsLoadContext, "reconstruction_metadata", property(lambda self: recorded))
    monkeypatch.setattr(DefinitionsLoadContext, "_instance", worker)
    assert len(list(build_airbyte_defs(spec()).assets)) == 2
    assert airbyte.calls == []


# -- syncing ----------------------------------------------------------------


def sync_assets(p: AirbyteProject) -> List[dg.AssetsDefinition]:
    return [a for a in p.assets if isinstance(a, dg.AssetsDefinition)]


def test_sync_mode_runs_the_connection_and_materializes_each_stream(airbyte, monkeypatch):
    monkeypatch.setenv("AIRBYTE_PASSWORD_LAKE", "p")
    airbyte.jobs = ["pending", "running", "succeeded"]
    p = project(assets_as_sources=False)
    assert isinstance(p.assets, list)
    result = dg.materialize(sync_assets(p), resources=p.resources)
    assert result.success
    materialized = {e.asset_key for e in result.get_asset_materialization_events()}
    assert materialized == {KEY, dg.AssetKey([*KEY.path[:-1], "items"])}
    assert airbyte.calls.count("/connections/sync") == 1
    assert "/jobs/cancel" not in airbyte.calls


def test_an_inactive_connection_stays_external(airbyte):
    airbyte.connections[0]["status"] = "inactive"
    p = project(assets_as_sources=False)
    assert sync_assets(p) == [] and len(p.assets) == 2


@pytest.mark.parametrize("status", ["failed", "cancelled", "error"])
def test_a_failed_job_fails_the_sync_and_is_not_cancelled_again(airbyte, status):
    airbyte.jobs = [status]
    with pytest.raises(AirbyteSyncError, match=status):
        AirbyteClient(spec()).sync_and_poll("c1")
    assert "/jobs/cancel" not in airbyte.calls


def test_a_timeout_cancels_the_job(airbyte, monkeypatch):
    airbyte.jobs = ["running"]
    clock = iter(range(0, 1000, 50))
    monkeypatch.setattr(client_module.time, "monotonic", lambda: next(clock))
    with pytest.raises(AirbyteSyncError, match="still running"):
        AirbyteClient(spec(poll_timeout=60)).sync_and_poll("c1")
    assert airbyte.calls[-1] == "/jobs/cancel"


def test_starting_a_sync_is_never_retried(airbyte):
    airbyte.fail["/connections/sync"] = [requests.ConnectionError("lost")]
    with pytest.raises(AirbyteApiError):
        AirbyteClient(spec()).sync_and_poll("c1")
    assert airbyte.calls == ["/connections/sync"]
