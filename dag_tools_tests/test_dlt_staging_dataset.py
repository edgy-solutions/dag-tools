"""``dest_config.staging`` names dlt's staging dataset for merge loads.

The key arrived in ``credentials.query`` -- a driver connection parameter --
and the destination kept dlt's default staging dataset ``<dataset>_staging``,
so a merge load issued CREATE SCHEMA for a schema nobody named. On an account
that may not create schemas that fails the load.

``get_destination`` now takes the key out of the connection parameters and
sets dlt's ``staging_dataset_name_layout`` from it, on every destination it
builds. An explicit ``destination.staging_dataset_name_layout`` that agrees
loads; one that disagrees is refused with both keys named.
"""
import pathlib
import sqlite3
from typing import Any, Callable, Dict, List, Tuple

import pytest

pytest.importorskip("dlt")
pytest.importorskip("duckdb")

import dlt
import duckdb
from dlt.common.schema import Schema

from dag_tools.asset_wrappers import dlt_assets_parsing
from dag_tools.asset_wrappers.dlt_assets_factory import (
    DltAssetGroupConfig,
    config_to_credentials,
)

SNOWFLAKE: Dict[str, Any] = {
    "drivername": "snowflake",
    "host": "h", "username": "u", "password": "p",
    "database": "analytics", "schema": "raw_zone",
}


def _staging_dataset(destination: Any, dataset: str = "raw_zone") -> str:
    """The staging dataset dlt's own client configuration resolves to."""
    config = destination.configuration(None, accept_partial=True)
    config._bind_dataset_name(dataset)
    return config.normalize_staging_dataset_name(Schema("s"))


# --- 6. the resolved client configuration -----------------------------------

def test_staging_names_the_staging_dataset_on_snowflake() -> None:
    destination = dlt_assets_parsing.get_destination(
        config_to_credentials({**SNOWFLAKE, "staging": "STAGE_X"}), {}
    )
    assert _staging_dataset(destination) == "STAGE_X"


def test_staging_is_no_longer_a_connection_parameter() -> None:
    destination = dlt_assets_parsing.get_destination(
        config_to_credentials({**SNOWFLAKE, "staging": "STAGE_X"}), {}
    )
    credentials = destination.configuration(None, accept_partial=True).credentials
    assert "staging" not in (credentials.query or {})
    assert "staging" not in credentials.to_url().render_as_string(hide_password=True)


def test_control_without_the_change_it_is_the_dataset_staging_default() -> None:
    """What the old path built: the credentials straight to dlt, no layout.

    The key rides in the URL as a connection parameter and the staging dataset
    is dlt's default -- the schema the load then tried to create.
    """
    credentials = config_to_credentials({**SNOWFLAKE, "staging": "STAGE_X"})
    destination = dlt.destinations.snowflake(credentials=credentials)
    assert _staging_dataset(destination) == "raw_zone_staging"
    resolved = destination.configuration(None, accept_partial=True).credentials
    assert "staging=STAGE_X" in resolved.to_url().render_as_string(hide_password=True)


def test_the_callers_credentials_object_is_not_mutated() -> None:
    """A caller that builds one credentials object and calls twice sees the key twice."""
    credentials = config_to_credentials({**SNOWFLAKE, "staging": "STAGE_X"})
    first = dlt_assets_parsing.get_destination(credentials, {})
    second = dlt_assets_parsing.get_destination(credentials, {})
    assert credentials.query == {"staging": "STAGE_X"}
    assert _staging_dataset(first) == _staging_dataset(second) == "STAGE_X"


def test_a_placeholder_layout_is_passed_through_as_dlts_layout() -> None:
    """The value IS dlt's layout: ``%s`` is replaced with the dataset name."""
    destination = dlt_assets_parsing.get_destination(
        config_to_credentials({**SNOWFLAKE, "staging": "%s_stage"}), {}
    )
    assert _staging_dataset(destination) == "raw_zone_stage"


# --- 5. the same meaning on every destination this library builds ----------

POSTGRES: Dict[str, Any] = {
    "drivername": "postgresql", "host": "h", "username": "u", "password": "p",
    "database": "analytics",
}
CLICKHOUSE: Dict[str, Any] = {
    "drivername": "clickhouse", "host": "h", "username": "u", "password": "p",
    "database": "analytics",
}
DATABRICKS: Dict[str, Any] = {
    "drivername": "databricks", "server_hostname": "h", "http_path": "/p",
    "access_token": "t", "catalog": "c",
}
FILESYSTEM: Dict[str, Any] = {"drivername": "filesystem"}


@pytest.mark.parametrize(
    "dest_config, destination_block",
    [
        (SNOWFLAKE, {}),
        (POSTGRES, {}),
        (CLICKHOUSE, {}),
        (DATABRICKS, {}),
        (FILESYSTEM, {"bucket_url": "file:///tmp/dag_tools_staging_test"}),
    ],
    ids=["snowflake", "postgres", "clickhouse", "databricks", "filesystem"],
)
def test_every_built_destination_gets_the_layout(
    dest_config: Dict[str, Any], destination_block: Dict[str, Any]
) -> None:
    destination = dlt_assets_parsing.get_destination(
        config_to_credentials({**dest_config, "staging": "STAGE_X"}), destination_block
    )
    assert destination.config_params["staging_dataset_name_layout"] == "STAGE_X"
    assert _staging_dataset(destination) == "STAGE_X"


def test_an_unbuilt_destination_refuses_the_key_by_name() -> None:
    """The fallback returns a bare string, which would drop the key silently."""
    with pytest.raises(ValueError, match=r"dest_config\.staging"):
        dlt_assets_parsing.get_destination(
            config_to_credentials({"drivername": "mssql", "host": "h", "staging": "X"}), {}
        )


def test_a_staging_config_names_its_own_key() -> None:
    with pytest.raises(ValueError, match=r"staging_config\.staging"):
        dlt_assets_parsing.get_destination(
            config_to_credentials({"drivername": "mssql", "host": "h", "staging": "X"}),
            {}, config_name="staging_config",
        )


# --- 8. both keys -------------------------------------------------------------

def test_both_keys_equal_loads() -> None:
    destination = dlt_assets_parsing.get_destination(
        config_to_credentials({**SNOWFLAKE, "staging": "STAGE_X"}),
        {"staging_dataset_name_layout": "STAGE_X"},
    )
    assert _staging_dataset(destination) == "STAGE_X"


def test_both_keys_different_is_refused_naming_both() -> None:
    with pytest.raises(ValueError) as refused:
        dlt_assets_parsing.get_destination(
            config_to_credentials({**SNOWFLAKE, "staging": "STAGE_X"}),
            {"staging_dataset_name_layout": "STAGE_Y"},
        )
    message = str(refused.value)
    assert "dest_config.staging" in message
    assert "dest_config.destination.staging_dataset_name_layout" in message
    assert "STAGE_X" in message and "STAGE_Y" in message


def test_the_explicit_key_alone_still_sets_the_layout() -> None:
    destination = dlt_assets_parsing.get_destination(
        config_to_credentials(dict(SNOWFLAKE)), {"staging_dataset_name_layout": "STAGE_Y"}
    )
    assert _staging_dataset(destination) == "STAGE_Y"


# --- 9. no key: as before -------------------------------------------------------

def test_no_staging_key_keeps_dlts_default_and_sends_no_layout() -> None:
    destination = dlt_assets_parsing.get_destination(config_to_credentials(dict(SNOWFLAKE)), {})
    assert "staging_dataset_name_layout" not in destination.config_params
    assert _staging_dataset(destination) == "raw_zone_staging"


def test_no_staging_key_leaves_the_other_connection_parameters_alone() -> None:
    credentials = config_to_credentials({**SNOWFLAKE, "warehouse": "wh", "role": "r"})
    destination = dlt_assets_parsing.get_destination(credentials, {})
    assert destination.config_params["credentials"] is credentials


def test_an_unbuilt_destination_without_the_key_still_falls_back() -> None:
    assert dlt_assets_parsing.get_destination(
        config_to_credentials({"drivername": "mssql", "host": "h"}), {}
    ) == "filesystem"


# --- 7. end to end: a merge load on DuckDB ---------------------------------------
#
# DuckDB is not a drivername `get_destination` builds, so the postgres arm is
# pointed at a DuckDB file: every parameter `get_destination` resolves from the
# YAML-shaped config reaches a real DuckDB destination, and dlt runs a real merge.


@pytest.fixture
def source_db(tmp_path: pathlib.Path) -> pathlib.Path:
    path = tmp_path / "source.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT)")
    conn.executemany("INSERT INTO widgets VALUES (?,?)", [(1, "a"), (2, "b")])
    conn.commit()
    conn.close()
    return path


def _duckdb_behind_postgres(
    monkeypatch: pytest.MonkeyPatch, warehouse: pathlib.Path
) -> List[Dict[str, Any]]:
    seen: List[Dict[str, Any]] = []
    real_duckdb: Callable[..., Any] = dlt.destinations.duckdb

    def _postgres(credentials: Any = None, **config: Any) -> Any:
        seen.append(config)
        return real_duckdb(str(warehouse), **config)

    monkeypatch.setattr(dlt_assets_parsing.dlt.destinations, "postgres", _postgres)
    return seen


def _merge_twice(
    source_db: pathlib.Path, dest_config: Dict[str, Any], tmp_path: pathlib.Path
) -> None:
    source_config = {
        "type": "sql_database", "drivername": "sqlite",
        "credentials": f"sqlite:///{source_db}", "database": "main", "schema": "main",
    }
    config = DltAssetGroupConfig(
        # A name per test: dlt keeps pipeline state on disk by name.
        name=f"stagingcheck_{tmp_path.name}", dest_schema="landing",
        hints={"widgets": {"primary_key": "id"}},
        pipeline_kwargs={"write_disposition": "merge"},
    )
    for _ in range(2):
        unit = dlt_assets_parsing.build_dlt_runnables(
            ["widgets"], source_config, dest_config, config
        )[0]
        unit.run()
        conn = sqlite3.connect(source_db)
        conn.execute("UPDATE widgets SET name = name || '!' WHERE id = 1")
        conn.commit()
        conn.close()


def _schemas_and_rows(warehouse: pathlib.Path) -> Tuple[List[str], List[Tuple[Any, ...]], List[str]]:
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        schemas = sorted(
            r[0] for r in con.execute(
                "SELECT DISTINCT table_schema FROM information_schema.tables"
            ).fetchall()
        )
        rows = con.execute("SELECT id, name FROM landing.widgets ORDER BY id").fetchall()
        staged = sorted(
            r[0] for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'stage_x'"
            ).fetchall()
        )
    finally:
        con.close()
    return schemas, rows, staged


DEST: Dict[str, Any] = {
    "drivername": "postgresql", "host": "h", "username": "u", "password": "p",
    "database": "warehouse", "schema": "landing",
}


def test_a_merge_load_stages_in_the_named_schema_and_creates_no_default(
    source_db: pathlib.Path, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    seen = _duckdb_behind_postgres(monkeypatch, warehouse)

    _merge_twice(source_db, {**DEST, "staging": "stage_x"}, tmp_path)

    schemas, rows, staged = _schemas_and_rows(warehouse)
    assert seen and all(c["staging_dataset_name_layout"] == "stage_x" for c in seen)
    assert "stage_x" in schemas
    assert "landing_staging" not in schemas
    assert "widgets" in staged
    assert rows == [(1, "a!"), (2, "b")]


def test_control_with_no_staging_key_the_merge_creates_the_default(
    source_db: pathlib.Path, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same load, no key: dlt's own ``<dataset>_staging``, as before."""
    warehouse = tmp_path / "warehouse.duckdb"
    seen = _duckdb_behind_postgres(monkeypatch, warehouse)

    _merge_twice(source_db, dict(DEST), tmp_path)

    schemas, rows, _ = _schemas_and_rows(warehouse)
    assert seen and all("staging_dataset_name_layout" not in c for c in seen)
    assert "landing_staging" in schemas
    assert "stage_x" not in schemas
    assert rows == [(1, "a!"), (2, "b")]
