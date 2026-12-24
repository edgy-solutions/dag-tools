"""`CustomDbtProjectComponent.connection` / `io_manager`: the profile variables come from a connections file."""
from __future__ import annotations

import os
import shutil
import sys
from unittest.mock import MagicMock
from pathlib import Path
from typing import Any, Dict, Iterator, Optional

import dagster as dg
import pytest
from dagster.components import ResolutionContext

pytest.importorskip("dagster_dbt")
pytest.importorskip("dbt.adapters.postgres")
pytest.importorskip("yaml")

from dag_tools.components.connections import ConnectionsComponent  # noqa: E402
from dag_tools.components.dbt_project import (  # noqa: E402
    CustomDbtProjectComponent,
    build_dbt_component,
)

CONNECTIONS = """
connections:
  warehouse_pg:
    protocol: postgresql
    host: warehouse
    port: 5432
    database: lake
    username: {env: PROJ_USER}
    password: {env: PROJ_SECRET}
resources:
  analytics_io_manager: {class: sql, connection: warehouse_pg, schema: marts}
  arrow_io_manager: {class: arrow, connection: warehouse_pg, uri_base: "s3://lake/arrow"}
"""
FILES = {
    "dbt_project.yml": 'name: proj\nversion: "1.0.0"\nconfig-version: 2\nprofile: proj\nmodel-paths: ["models"]\n',
    "profiles.yml": """
proj:
  target: dev
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('DBT_PROJ_HOST') }}"
      port: "{{ env_var('DBT_PROJ_PORT') | int }}"
      user: "{{ env_var('DBT_PROJ_USERNAME') }}"
      password: "{{ env_var('DBT_PROJ_PASSWORD') }}"
      dbname: "{{ env_var('DBT_PROJ_DATABASE') }}"
      schema: "{{ env_var('DBT_PROJ_SCHEMA', 'marts') }}"
      threads: 1
""",
    "models/stg.sql": "select 1 as id",
}
CONN = {"component": "connections", "name": "warehouse_pg"}
IO = {"component": "connections", "name": "analytics_io_manager"}
LOGIN = ("HOST", "PORT", "USERNAME", "PASSWORD", "DATABASE")
HAS_LOAD_COMPONENT = hasattr(dg.ComponentLoadContext, "load_component")


class _Context:
    """Enough of a load context for `Component.load`; it can load one file, or none."""

    def __init__(self, loaded: Any = None, can_load: bool = True) -> None:
        self.resolution_context = ResolutionContext.default()
        self.project_root = Path(".")
        self.path = Path(".")
        self.loaded = loaded
        self.build_defs = lambda path: None
        self.component_tree = MagicMock()
        self.component_path = MagicMock()
        # dagster 1.13.30 and later read `component_loc` where earlier versions read `component_path`.
        self.component_loc = self.component_path
        # dagster 1.12 reads these two as plain attributes while it builds its deprecated
        # template names (Component.load), whether or not the file loads anything. They are
        # not the `load_component` the code under test looks for, so `can_load=False` still
        # reads as a context that cannot load; calling `load_component_at_path` then fails.
        self.load_component_at_path = self._load_at_path if can_load else self._cannot_load
        self.build_defs_at_path = self.build_defs
        if can_load:
            self.load_component = lambda path: self.loaded

    def _load_at_path(self, path: Any) -> Any:
        return self.loaded

    def _cannot_load(self, path: Any) -> Any:
        raise AssertionError("this context cannot load a component")

    def with_rendering_scope(self, scope: Any) -> "_Context":
        return self


@pytest.fixture(autouse=True)
def _environment() -> Iterator[None]:
    before = dict(os.environ)
    for name in os.environ.copy():
        if name.startswith("DBT_PROJ") or name.startswith("PROJ_"):
            del os.environ[name]
    os.environ["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{before.get('PATH', '')}"
    os.environ.update(PROJ_USER="svc", PROJ_SECRET="s3cret")
    yield
    os.environ.clear()
    os.environ.update(before)


@pytest.fixture
def project_dir(tmp_path: Path) -> Path:
    if not shutil.which("dbt"):
        pytest.skip("the dbt CLI is not installed next to this interpreter")
    for name, text in FILES.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)
    return tmp_path


def attributes(project_dir: Path, **extra: Any) -> Dict[str, Any]:
    return {"project": {"project_dir": str(project_dir), "profiles_dir": str(project_dir)}, **extra}


def connections() -> ConnectionsComponent:
    return ConnectionsComponent.resolve_from_yaml(CONNECTIONS)


def load(
    project_dir: Path, loaded: Any = "default", can_load: bool = True, **extra: Any
) -> CustomDbtProjectComponent:
    context = _Context(connections() if loaded == "default" else loaded, can_load)
    model = CustomDbtProjectComponent.get_model_cls()(**attributes(project_dir, **extra))
    return CustomDbtProjectComponent.load(model, context)  # type: ignore[arg-type]


def env(*names: str, prefix: str = "DBT_PROJ") -> Dict[str, Optional[str]]:
    return {n: os.environ.get(f"{prefix}_{n}") for n in names}


# 1 and 2. what is set --------------------------------------------------------------------

def test_a_connection_sets_the_login_variables(project_dir: Path) -> None:
    load(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ")
    assert env(*LOGIN) == {
        "HOST": "warehouse", "PORT": "5432", "USERNAME": "svc", "PASSWORD": "s3cret", "DATABASE": "lake",
    }
    assert "DBT_PROJ_SCHEMA" not in os.environ


def test_a_trailing_underscore_on_the_prefix_makes_no_difference(project_dir: Path) -> None:
    load(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ_")
    assert env(*LOGIN)["HOST"] == "warehouse"
    assert "DBT_PROJ__HOST" not in os.environ


def test_an_io_manager_adds_its_schema_and_gives_the_key(project_dir: Path) -> None:
    component = load(project_dir, io_manager=IO, profile_env_prefix="DBT_PROJ")
    assert env(*LOGIN, "SCHEMA")["SCHEMA"] == "marts"
    assert env(*LOGIN)["PASSWORD"] == "s3cret"
    assert component.io_manager_key == "analytics_io_manager"


def test_a_written_io_manager_key_may_repeat_the_name(project_dir: Path) -> None:
    component = load(
        project_dir, io_manager=IO, profile_env_prefix="DBT_PROJ", io_manager_key="analytics_io_manager"
    )
    assert component.io_manager_key == "analytics_io_manager"


def test_a_different_io_manager_key_is_refused(project_dir: Path) -> None:
    with pytest.raises(ValueError, match="io_manager_key is 'other' but io_manager names 'analytics_io_manager'"):
        load(project_dir, io_manager=IO, profile_env_prefix="DBT_PROJ", io_manager_key="other")


def test_a_resource_that_is_not_sql_is_refused(project_dir: Path) -> None:
    ref = {"component": "connections", "name": "arrow_io_manager"}
    with pytest.raises(ValueError, match=r"io_manager .*'arrow_io_manager' is a .*only SQL IO managers"):
        load(project_dir, io_manager=ref, profile_env_prefix="DBT_PROJ")


def test_other_profile_env_entries_are_kept(project_dir: Path) -> None:
    load(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ", profile_env={"DBT_PROJ_EXTRA": "x"})
    assert os.environ["DBT_PROJ_EXTRA"] == "x"
    assert os.environ["DBT_PROJ_HOST"] == "warehouse"


# 3. the prepare-and-package path -----------------------------------------------------------

def test_load_sets_them_without_building_definitions_and_dbt_parses(project_dir: Path) -> None:
    component = load(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ")
    project: Any = component.project
    if not hasattr(project, "preparer"):
        project = component.dbt_project
    project.preparer.prepare(project)
    assert project.manifest_path.exists()


# 4. refusals -----------------------------------------------------------------------------

def test_a_reference_of_another_shape_is_refused(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=r"connection: expected \{component: <path under defs>, name: <name>\}"):
        build_dbt_component(attributes(
            project_dir, connection={"component": "connections"}, profile_env_prefix="DBT_PROJ"
        ))
    with pytest.raises(ValueError, match="io_manager: expected"):
        build_dbt_component(attributes(project_dir, io_manager="warehouse_pg", profile_env_prefix="DBT_PROJ"))


def test_both_references_are_refused(project_dir: Path) -> None:
    with pytest.raises(ValueError, match="connection and io_manager are both written"):
        build_dbt_component(attributes(project_dir, connection=CONN, io_manager=IO, profile_env_prefix="P"))


def test_a_reference_needs_a_prefix(project_dir: Path) -> None:
    with pytest.raises(ValueError, match="connection needs profile_env_prefix"):
        build_dbt_component(attributes(project_dir, connection=CONN))


def test_a_prefix_needs_a_reference(project_dir: Path) -> None:
    with pytest.raises(ValueError, match="profile_env_prefix is written but neither"):
        build_dbt_component(attributes(project_dir, profile_env_prefix="DBT_PROJ"))


def test_a_variable_two_places_set_is_refused_by_name(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=r"connection .* sets \['DBT_PROJ_HOST'\], which profile_env also writes"):
        load(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ", profile_env={"DBT_PROJ_HOST": "x"})


def test_another_kind_of_component_is_refused(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=r"connection \('connections'\): this is a str, not a ConnectionsComponent"):
        load(project_dir, loaded="not a component", connection=CONN, profile_env_prefix="DBT_PROJ")


def test_an_unknown_name_is_refused_with_the_field(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=r"connection \('connections'\): .*nope"):
        load(project_dir, connection={**CONN, "name": "nope"}, profile_env_prefix="DBT_PROJ")
    with pytest.raises(ValueError, match=r"io_manager \('connections'\): .*nope"):
        load(project_dir, io_manager={**IO, "name": "nope"}, profile_env_prefix="DBT_PROJ")


def test_without_load_component_the_refusal_names_the_version(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=rf"needs Dagster 1.12.3 or newer; Dagster {dg.__version__} is installed"):
        # Dagster 1.10 has no `load_component`; on 1.13 `load` reads the attribute, so ask `_derive`.
        component = CustomDbtProjectComponent.resolve_from_dict(
            attributes(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ")
        )
        component._derive(_Context(can_load=False))


def test_a_hand_built_component_with_a_reference_is_refused(project_dir: Path) -> None:
    with pytest.raises(ValueError, match="connection names another component"):
        build_dbt_component(attributes(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ"))


def test_build_defs_without_a_context_is_refused(project_dir: Path) -> None:
    component = CustomDbtProjectComponent.resolve_from_dict(
        attributes(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ")
    )
    with pytest.raises(ValueError, match="connection names another component"):
        component.build_defs(None)


# 5. an unset reference ---------------------------------------------------------------------

def test_an_unset_reference_fails_the_run_and_not_the_load(project_dir: Path) -> None:
    del os.environ["PROJ_SECRET"]
    component = load(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ", prepare_if_dev=False)
    assert os.environ["DBT_PROJ_HOST"] == "warehouse"
    assert "DBT_PROJ_PASSWORD" not in os.environ
    with pytest.raises(ValueError, match="connection.DBT_PROJ_PASSWORD: .*PROJ_SECRET is not set"):
        next(iter(component.execute(None, None)))  # type: ignore[arg-type]


# 6. nothing changes without the keys -------------------------------------------------------

def test_a_component_without_the_keys_sets_what_profile_env_says(project_dir: Path) -> None:
    component = build_dbt_component(attributes(project_dir, profile_env={"DBT_PROJ_HOST": "h"}))
    assert (component.connection, component.io_manager, component.profile_env_prefix) == (None, None, None)
    assert os.environ["DBT_PROJ_HOST"] == "h"


# 7. the real loader ----------------------------------------------------------------------

@pytest.mark.skipif(not HAS_LOAD_COMPONENT, reason="needs Dagster 1.12.3 or newer")
def test_the_real_tree_loads_it_and_dbt_parses_what_it_set(
    project_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dagster.components.testing import create_defs_folder_sandbox

    monkeypatch.chdir(project_dir)
    monkeypatch.setenv("PROJ_USER", "svc")
    monkeypatch.setenv("PROJ_SECRET", "s3cret")
    monkeypatch.setenv("DAGSTER_IS_DEV_CLI", "1")
    with create_defs_folder_sandbox() as sandbox:
        sandbox.scaffold_component(
            ConnectionsComponent, defs_path="connections",
            defs_yaml_contents={
                "type": "dag_tools.components.connections.component.ConnectionsComponent",
                "attributes": {
                    "connections": {"warehouse_pg": {
                        "protocol": "postgresql", "host": "warehouse", "port": 5432, "database": "lake",
                        "username": {"env": "PROJ_USER"}, "password": {"env": "PROJ_SECRET"},
                    }},
                    "resources": {"analytics_io_manager": {
                        "class": "sql", "connection": "warehouse_pg", "schema": "marts",
                    }},
                },
            },
        )
        sandbox.scaffold_component(
            CustomDbtProjectComponent, defs_path="proj",
            defs_yaml_contents={
                "type": "dag_tools.components.dbt_project.component.CustomDbtProjectComponent",
                "attributes": {
                    **attributes(project_dir),
                    "io_manager": IO,
                    "profile_env_prefix": "DBT_PROJ",
                },
            },
        )
        # Loading without building definitions is what prepare-and-package does.
        with sandbox.build_component_tree() as tree:
            tree.get_all_components(CustomDbtProjectComponent)
        assert env(*LOGIN, "SCHEMA") == {
            "HOST": "warehouse", "PORT": "5432", "USERNAME": "svc", "PASSWORD": "s3cret",
            "DATABASE": "lake", "SCHEMA": "marts",
        }
        for name in os.environ.copy():
            if name.startswith("DBT_PROJ"):
                monkeypatch.delenv(name)
        with sandbox.load_component_and_build_defs(defs_path=sandbox.defs_folder_path / "proj") as (_, built):
            assert env(*LOGIN, "SCHEMA")["SCHEMA"] == "marts"
            (assets,) = [a for a in built.assets or [] if isinstance(a, dg.AssetsDefinition)]
            assert [k.to_user_string() for k in assets.keys] == ["dbt/lake/marts/stg"]
            assert {assets.get_io_manager_key_for_asset_key(k) for k in assets.keys} == {"analytics_io_manager"}


# 8. profile_env_placeholder ------------------------------------------------------------------

def connections_with(**settings: str) -> ConnectionsComponent:
    text = CONNECTIONS
    for key, value in settings.items():
        text = text.replace(f"{key}: lake" if key == "database" else f"{key}: marts", f"{key}: {value}")
    return ConnectionsComponent.resolve_from_yaml(text)


def test_a_placeholder_fills_an_unset_connection_login_setting(project_dir: Path) -> None:
    del os.environ["PROJ_SECRET"]
    load(project_dir, connection=CONN, profile_env_prefix="DBT_PROJ", prepare_if_dev=False,
         profile_env_placeholder="unset")
    assert os.environ["DBT_PROJ_PASSWORD"] == "unset"
    assert os.environ["DBT_PROJ_HOST"] == "warehouse"


def test_an_unset_connection_database_is_refused_at_load(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=r"connection\.DBT_PROJ_DATABASE: .*PROJ_DB is not set"):
        load(project_dir, loaded=connections_with(database="{env: PROJ_DB}"), connection=CONN,
             profile_env_prefix="DBT_PROJ_", prepare_if_dev=False, profile_env_placeholder="unset")


def test_an_unset_io_manager_schema_is_refused_at_load(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=r"io_manager\.DBT_PROJ_SCHEMA: .*PROJ_SCHEMA is not set"):
        load(project_dir, loaded=connections_with(schema="{env: PROJ_SCHEMA}"), io_manager=IO,
             profile_env_prefix="DBT_PROJ", prepare_if_dev=False, profile_env_placeholder="unset")


def test_a_set_connection_database_is_fine_with_the_placeholder(project_dir: Path) -> None:
    os.environ["PROJ_DB"] = "lake2"
    load(project_dir, loaded=connections_with(database="{env: PROJ_DB}"), connection=CONN,
         profile_env_prefix="DBT_PROJ", prepare_if_dev=False, profile_env_placeholder="unset")
    assert os.environ["DBT_PROJ_DATABASE"] == "lake2"


def test_an_unset_database_without_the_placeholder_is_skipped_as_before(project_dir: Path) -> None:
    load(project_dir, loaded=connections_with(database="{env: PROJ_DB}"), connection=CONN,
         profile_env_prefix="DBT_PROJ", prepare_if_dev=False)
    assert "DBT_PROJ_DATABASE" not in os.environ


def test_a_misspelt_placeholder_attribute_is_refused(project_dir: Path) -> None:
    with pytest.raises(Exception, match="profile_env_placeholdr"):
        load(project_dir, profile_env_placeholdr="unset")
