"""A Postgres SQL io manager whose target resolves no schema is refused at load."""
from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pytest

pytest.importorskip("pandas")
pytest.importorskip("connectorx")

import dagster as dg  # noqa: E402
import pandas as pd  # noqa: E402

from dag_tools.io_managers import SchemaNotResolved, check_sql_targets  # noqa: E402
from dag_tools.io_managers.sql import ConfigurableSQLIOManager, SQLConfig, SQLIOManager  # noqa: E402

FRAME = pd.DataFrame({"a": [1]})


def _manager(schema: Optional[str] = None, protocol: str = "postgresql") -> ConfigurableSQLIOManager:
    return ConfigurableSQLIOManager(config=SQLConfig(
        protocol=protocol, host="db.harbour.local", port=5432, database="ledger",
        schema=schema, username="u", password="pw",
    ))


def _defs(assets: List[Any], schema: Optional[str] = None, **resources: Any) -> dg.Definitions:
    return dg.Definitions(assets=assets, resources={"io_manager": _manager(schema), **resources})


def _refusal(defs: dg.Definitions) -> str:
    with pytest.raises(SchemaNotResolved) as excinfo:
        check_sql_targets(defs)
    return str(excinfo.value)


@pytest.fixture
def writes(monkeypatch: pytest.MonkeyPatch) -> List[Tuple[Optional[str], str]]:
    seen: List[Tuple[Optional[str], str]] = []

    def to_sql(self: pd.DataFrame, name: str, schema: Optional[str] = None, **kw: Any) -> None:
        seen.append((schema, name))

    monkeypatch.setattr(pd.DataFrame, "to_sql", to_sql)
    return seen


def _write(manager: SQLIOManager, key: List[str]) -> None:
    manager.handle_output(dg.build_output_context(asset_key=dg.AssetKey(key)), FRAME)


def test_a_bare_key_is_refused_naming_asset_io_key_and_line() -> None:
    @dg.asset(io_manager_key="pg")
    def berths() -> pd.DataFrame:
        return FRAME

    message = _refusal(dg.Definitions(assets=[berths], resources={"pg": _manager()}))
    assert message == (
        'asset ["berths"]: its Postgres io manager "pg" names no schema. '
        'Add "schema: <name>" under that io manager\'s config.'
    )
    check_sql_targets(dg.Definitions(assets=[berths], resources={"pg": _manager("harbour")}))


def test_a_multi_asset_names_only_the_bare_output() -> None:
    @dg.multi_asset(outs={
        "bare": dg.AssetOut(key=dg.AssetKey(["ledger"])),
        "qualified": dg.AssetOut(key=dg.AssetKey(["harbour", "berths"])),
    })
    def two():
        return FRAME, FRAME

    message = _refusal(_defs([two]))
    assert '["ledger"]' in message and "berths" not in message
    check_sql_targets(_defs([two], schema="harbour"))


def test_a_graph_backed_asset_is_refused() -> None:
    @dg.op
    def load() -> pd.DataFrame:
        return FRAME

    @dg.graph_asset
    def berths():
        return load()

    assert '["berths"]' in _refusal(_defs([berths]))
    check_sql_targets(_defs([berths], schema="harbour"))


def test_an_outputs_own_io_manager_key_is_followed() -> None:
    @dg.multi_asset(outs={"berths": dg.AssetOut(io_manager_key="pg")})
    def per_output():
        return FRAME

    resources: Dict[str, Any] = {"io_manager": dg.mem_io_manager, "pg": _manager()}
    assert '"pg"' in _refusal(dg.Definitions(assets=[per_output], resources=resources))
    check_sql_targets(dg.Definitions(
        assets=[per_output], resources={**resources, "pg": _manager("harbour")}
    ))


def test_a_non_sql_output_key_is_not_checked_under_a_postgres_default() -> None:
    @dg.multi_asset(outs={"berths": dg.AssetOut(io_manager_key="memory")})
    def per_output():
        return FRAME

    check_sql_targets(_defs([per_output], memory=dg.mem_io_manager))


def test_a_partitioned_asset_needs_schema_even_with_a_qualified_key() -> None:
    @dg.asset(key=["harbour", "berths"], partitions_def=dg.StaticPartitionsDefinition(["north"]))
    def berths() -> pd.DataFrame:
        return FRAME

    assert '["harbour", "berths"]' in _refusal(_defs([berths]))
    check_sql_targets(_defs([berths], schema="harbour"))


def test_clickhouse_with_no_schema_is_not_refused() -> None:
    @dg.asset
    def berths() -> pd.DataFrame:
        return FRAME

    check_sql_targets(dg.Definitions(
        assets=[berths], resources={"io_manager": _manager(protocol="clickhouse")}
    ))
    assert SQLIOManager(_manager(protocol="clickhouse").config).mesh_uri(["berths"]).endswith(
        "/public/berths"
    )
    check_sql_targets(_defs([berths], schema="harbour"))


def test_write_advertisement_and_check_share_one_resolver(
    monkeypatch: pytest.MonkeyPatch, writes: List[Tuple[Optional[str], str]]
) -> None:
    resolved: List[List[str]] = []

    def resolve(self: SQLIOManager, path: Any) -> Tuple[str, str]:
        resolved.append(list(path))
        return "harbour_x", "t"

    monkeypatch.setattr(SQLIOManager, "resolve_target", resolve)

    @dg.asset
    def berths() -> pd.DataFrame:
        return FRAME

    manager = SQLIOManager(_manager().config)
    _write(manager, ["berths"])
    assert writes == [("harbour_x", "t")]
    assert manager.mesh_uri(["berths"]).endswith("/harbour_x/t")
    resolved.clear()
    check_sql_targets(_defs([berths]))  # no schema anywhere: passes only through the resolver
    assert resolved == [["berths"]]


@pytest.mark.parametrize(
    "schema, key, expected",
    [(None, ["harbour", "berths"], "harbour"), ("ledger", ["berths"], "ledger")],
    ids=["qualified", "configured"],
)
def test_advertised_equals_written(
    schema: Optional[str], key: List[str], expected: str,
    writes: List[Tuple[Optional[str], str]],
) -> None:
    manager = SQLIOManager(_manager(schema).config)
    _write(manager, key)
    assert writes == [(expected, "berths")]
    assert manager.mesh_uri(key).split("/")[-2:] == [expected, "berths"]


def test_advertised_equals_written_for_an_airbyte_default_schema(
    writes: List[Tuple[Optional[str], str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from dag_tools.components.airbyte import component as airbyte

    class _Spec:
        logins: List[Any] = []
        source_resolver_names = ["default"]

    class _Block:
        io_manager = None
        protocol = "postgresql"
        default_schema = "public"

    class _Destination:
        host, port, database, schema_name, type = "db.harbour.local", 5432, "ledger", None, "postgres"

    class _Snapshot:
        name, destination = "harbour", _Destination()

    class _Connection:
        block, snapshot = _Block(), _Snapshot()

    class _Login:
        username, username_env, password_env = "u", None, "HARBOUR_PW"

    monkeypatch.setattr(airbyte, "find_login", lambda spec, connection: _Login())
    factory = airbyte.build_io_manager(_Spec(), _Connection())

    # Dagster resolves the EnvVar at run time; stand in for that here.
    manager = SQLIOManager(factory.config.model_copy(update={"password": "pw"}))
    _write(manager, ["berths"])
    assert writes == [("public", "berths")]
    assert manager.mesh_uri(["berths"]).split("/")[-2:] == ["public", "berths"]


@pytest.mark.parametrize("schema", [None, "harbour"])
def test_env_var_connection_settings_are_not_read_at_load(
    schema: Optional[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("HARBOUR_PW", raising=False)

    @dg.asset
    def berths() -> pd.DataFrame:
        return FRAME

    config = _manager(schema).config.model_copy(update={
        name: dg.EnvVar("HARBOUR_PW") for name in ("host", "database", "username", "password")
    })
    defs = dg.Definitions(
        assets=[berths], resources={"io_manager": ConfigurableSQLIOManager(config=config)}
    )
    if schema:
        check_sql_targets(defs)
    else:
        assert '["berths"]' in _refusal(defs)


def test_a_read_and_an_advertisement_with_no_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    queries: List[str] = []
    monkeypatch.setattr(
        "dag_tools.io_managers.sql.cx.read_sql",
        lambda query, conn: queries.append(query) or FRAME,
    )
    context = dg.build_input_context(asset_key=dg.AssetKey(["berths"]))

    bare = SQLIOManager(_manager().config)
    with pytest.raises(SchemaNotResolved, match="berths"):
        bare.load_input(context)
    assert queries == []
    assert bare.mesh_uri(["berths"]) is None
    assert _manager().physical_coordinates(["berths"]) is None

    SQLIOManager(_manager("harbour").config).load_input(context)
    assert queries[0].split() == ["SELECT", "*", "FROM", '"harbour".berths']


def test_unchecked_definitions_refuse_at_the_write(
    writes: List[Tuple[Optional[str], str]]
) -> None:
    @dg.asset
    def berths() -> pd.DataFrame:
        return FRAME

    defs = _defs([berths])
    manager = defs.resources["io_manager"].create_io_manager(None)
    with pytest.raises(SchemaNotResolved, match='"berths"'):
        _write(manager, ["berths"])
    assert writes == []

    _write(_manager("harbour").create_io_manager(None), ["berths"])
    assert writes == [("harbour", "berths")]


# project_defs ---------------------------------------------------------------

@pytest.mark.skipif(
    not (hasattr(dg, "load_from_defs_folder") and hasattr(dg, "ComponentTree")),
    reason="needs Dagster 1.11 or newer",
)
@pytest.mark.parametrize("schema", [None, "harbour"])
def test_the_project_loader_runs_the_check(
    schema: Optional[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dag_tools import project_defs

    module = "proj_" + uuid.uuid4().hex[:8]
    folder = tmp_path / module / "defs" / "berths"
    folder.mkdir(parents=True)
    (tmp_path / "dg.toml").write_text(f'[project]\nroot_module = "{module}"\n')
    config = {
        "protocol": "postgresql", "host": "db.harbour.local", "database": "ledger",
        "username": "u", "password": "pw", **({"schema": schema} if schema else {}),
    }
    (folder / "assets.py").write_text(
        "import dagster as dg\n"
        "from dag_tools.io_managers.sql import ConfigurableSQLIOManager, SQLConfig\n\n"
        "@dg.asset\ndef berths():\n    return None\n\n"
        "@dg.definitions\ndef resources():\n"
        "    return dg.Definitions(assets=[berths], resources={'io_manager': ConfigurableSQLIOManager(\n"
        f"        config=SQLConfig.model_validate({json.dumps(config)}))}})\n"
    )
    monkeypatch.setenv(project_defs.ROOT_VARIABLE, str(tmp_path))
    monkeypatch.setattr(sys, "path", list(sys.path))
    try:
        if schema:
            assert project_defs._load().assets
        else:
            with pytest.raises(SchemaNotResolved, match=r'asset \["berths"\]'):
                project_defs._load()
    finally:
        for name in [n for n in sys.modules if n.startswith(module)]:
            del sys.modules[name]


# grist ----------------------------------------------------------------------

@pytest.mark.parametrize("schema", [None, "harbour"])
def test_a_grist_ingest_needs_schema(schema: Optional[str]) -> None:
    from dag_tools.components.grist_ingest.component import GristIngestComponent

    component = GristIngestComponent(
        grist={"host": "grist.harbour.local", "org": "harbour", "token": "tok"},
        postgres={
            "protocol": "postgresql", "host": "db.harbour.local", "database": "ledger",
            "username": "u", "password": "pw", **({"schema": schema} if schema else {}),
        },
        name="berths",
    )
    if schema:
        assert component.build_defs(None).assets
    else:
        with pytest.raises(SchemaNotResolved, match=r'asset \["berths_ingest"\]'):
            component.build_defs(None)


@pytest.mark.parametrize("schema", [None, "harbour"])
def test_an_assets_own_resource_defs_are_checked(schema: Optional[str]) -> None:
    @dg.asset(io_manager_key="harbour_io", resource_defs={"harbour_io": _manager(schema)})
    def berths() -> pd.DataFrame:
        return FRAME

    defs = dg.Definitions(assets=[berths])
    if schema is None:
        assert '["berths"]' in _refusal(defs) and '"harbour_io"' in _refusal(defs)
    else:
        check_sql_targets(defs)


def test_an_unreadable_asset_level_config_is_refused_without_its_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @dg.asset(io_manager_key="harbour_io", resource_defs={"harbour_io": _manager()})
    def berths() -> pd.DataFrame:
        return FRAME

    defs = dg.Definitions(assets=[berths])
    rd = berths.resource_defs["harbour_io"]
    bad = {"config": {"protocol": "postgresql", "password": "harbour-secret", "port": "not-a-port"}}
    monkeypatch.setattr(type(rd.config_schema), "default_value", property(lambda self: bad))
    message = _refusal(defs)
    assert "could not be read" in message
    assert "harbour-secret" not in message


@pytest.mark.parametrize("protocol", ["postgresql+psycopg2", "postgres"])
def test_a_driver_suffixed_postgres_protocol_is_postgres(protocol: str) -> None:
    @dg.asset
    def berths() -> pd.DataFrame:
        return FRAME

    defs = dg.Definitions(assets=[berths], resources={"io_manager": _manager(protocol=protocol)})
    assert '["berths"]' in _refusal(defs)


def test_a_partition_resolves_through_the_configured_resolver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dag_tools.io_managers import sql

    monkeypatch.setitem(sql._source_fns, "harbour_qualified", lambda path: f"harbour.{path[-1]}")
    manager = ConfigurableSQLIOManager(config=SQLConfig(
        protocol="postgresql", host="db.harbour.local", database="ledger",
        username="u", password="pw", get_source_fn="harbour_qualified",
    ))

    @dg.asset(partitions_def=dg.StaticPartitionsDefinition(["north"]))
    def berths() -> pd.DataFrame:
        return FRAME

    check_sql_targets(dg.Definitions(assets=[berths], resources={"io_manager": manager}))


# Not checked at load: refused at the first write or read -------------------

@pytest.mark.parametrize("schema", [None, "harbour"])
def test_an_op_output_is_refused_at_the_write(
    schema: Optional[str], writes: List[Tuple[Optional[str], str]]
) -> None:
    # This io manager writes asset outputs only, as before: an op output has no
    # asset key, so it is refused at the write with or without a schema.
    @dg.op(out=dg.Out(io_manager_key="pg"))
    def berths() -> pd.DataFrame:
        return FRAME

    @dg.job(resource_defs={"pg": _manager(schema)})
    def harbour_job() -> None:
        berths()

    check_sql_targets(dg.Definitions(jobs=[harbour_job]))
    result = harbour_job.execute_in_process(raise_on_error=False)
    assert not result.success
    assert writes == []
    failure = result.failure_data_for_node("berths")
    assert failure is not None and failure.error.cls_name == "DagsterInvariantViolationError"


def test_a_source_asset_is_refused_at_the_read(monkeypatch: pytest.MonkeyPatch) -> None:
    queries: List[str] = []
    monkeypatch.setattr(
        "dag_tools.io_managers.sql.cx.read_sql",
        lambda query, conn: queries.append(query) or FRAME,
    )
    berths = dg.SourceAsset(key="berths", io_manager_key="pg")

    @dg.asset(io_manager_key="mem")
    def moorings(berths: pd.DataFrame) -> pd.DataFrame:
        return berths

    resources = {"pg": _manager(), "mem": dg.InMemoryIOManager()}
    check_sql_targets(dg.Definitions(assets=[berths, moorings], resources=resources))
    result = dg.materialize([berths, moorings], resources=resources, raise_on_error=False)
    assert not result.success
    assert queries == []
    failure = result.failure_data_for_node("moorings")
    assert failure is not None and failure.error.cause.cls_name == "SchemaNotResolved"


def test_a_missing_io_manager_key_is_refused_without_its_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @dg.asset
    def berths() -> pd.DataFrame:
        return FRAME

    def no_key(self: Any, key: Any) -> str:
        raise KeyError("harbour-secret")

    monkeypatch.setattr(dg.AssetsDefinition, "get_io_manager_key_for_asset_key", no_key)
    message = _refusal(_defs([berths]))
    assert message == 'asset ["berths"]: no io manager key could be found (KeyError).'
    assert "harbour-secret" not in message
