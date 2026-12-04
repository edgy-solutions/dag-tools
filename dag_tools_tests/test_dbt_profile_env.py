"""`CustomDbtProjectComponent.profile_env`: what `profiles.yml` reads with `env_var()`.

`dbt parse` opens no connection, so no database is needed.
"""
from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path
from typing import Any, Dict, Iterator

import dagster as dg
import pytest

pytest.importorskip("dagster_dbt")
pytest.importorskip("dbt.adapters.postgres")

from dagster_dbt import DbtCliResource, DbtProject, DbtProjectComponent  # noqa: E402

from dag_tools.components.dbt_project import (  # noqa: E402
    build_dbt_component,
    build_dbt_defs,
)
from dag_tools.utils.env import ExpandedEnvVar  # noqa: E402

FILES = {
    "dbt_project.yml": """
name: shop
version: "1.0.0"
config-version: 2
profile: shop
model-paths: ["models"]
""",
    "profiles.yml": """
shop:
  target: dev
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('DBT_SHOP_HOST') }}"
      port: "{{ env_var('DBT_SHOP_PORT') | int }}"
      user: u
      password: "{{ env_var('DBT_SHOP_PASSWORD') }}"
      dbname: "{{ env_var('DBT_SHOP_DATABASE') }}"
      schema: marts
      threads: 1
""",
    "models/stg.sql": "select 1 as id",
}
VALUES: Dict[str, Any] = {
    "DBT_SHOP_HOST": "warehouse",
    "DBT_SHOP_PORT": 5432,
    "DBT_SHOP_PASSWORD": {"env": "SHOP_SECRET"},
    "DBT_SHOP_DATABASE": "lake",
}


@pytest.fixture(autouse=True)
def _environment() -> Iterator[None]:
    before = dict(os.environ)
    for name in (*VALUES, "SHOP_SECRET"):
        os.environ.pop(name, None)
    # `python -m pytest` does not put the venv's own scripts on PATH.
    os.environ["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{before.get('PATH', '')}"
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
    project = {"project_dir": str(project_dir), "profiles_dir": str(project_dir)}
    return {"project": project, "profile_env": VALUES, **extra}


def only_asset(defs: dg.Definitions) -> dg.AssetsDefinition:
    (assets,) = defs.assets or []
    assert isinstance(assets, dg.AssetsDefinition)
    return assets


def test_dbt_parses_a_profile_that_only_the_component_can_fill(project_dir):
    os.environ["SHOP_SECRET"] = "s3cret"
    os.environ["DAGSTER_IS_DEV_CLI"] = "1"
    defs = build_dbt_defs(attributes(project_dir))
    # Rendered from the profile, so the values reached dbt itself.
    assert [k.to_user_string() for k in only_asset(defs).keys] == ["dbt/lake/marts/stg"]


def test_the_values_are_there_for_a_component_whose_definitions_are_never_built(project_dir):
    os.environ["SHOP_SECRET"] = "s3cret"
    component = build_dbt_component(attributes(project_dir))
    project: Any = component.project
    if not isinstance(project, DbtProject):
        project = component.dbt_project
    project.preparer.prepare(project)
    assert project.manifest_path.exists()


def test_a_run_sets_them_for_the_dbt_it_starts(project_dir, monkeypatch):
    os.environ["SHOP_SECRET"] = "s3cret"
    os.environ["DAGSTER_IS_DEV_CLI"] = "1"
    seen: Dict[str, str] = {}

    def execute(self, context, dbt):
        assert isinstance(dbt, DbtCliResource)
        seen.update(os.environ)
        yield from ()

    monkeypatch.setattr(DbtProjectComponent, "execute", execute)
    asset = only_asset(build_dbt_defs(attributes(project_dir)))
    os.environ["DBT_SHOP_HOST"] = "another project's"
    dg.materialize([asset], raise_on_error=False)
    assert {name: seen[name] for name in VALUES} == {
        "DBT_SHOP_HOST": "warehouse",
        "DBT_SHOP_PORT": "5432",
        "DBT_SHOP_PASSWORD": "s3cret",
        "DBT_SHOP_DATABASE": "lake",
    }


def test_an_unset_reference_fails_the_run_and_not_the_load(project_dir):
    component = build_dbt_component(attributes(project_dir, prepare_if_dev=False))
    assert os.environ["DBT_SHOP_HOST"] == "warehouse"
    assert "DBT_SHOP_PASSWORD" not in os.environ
    with pytest.raises(ValueError, match="profile_env.DBT_SHOP_PASSWORD: .*SHOP_SECRET is not set"):
        next(iter(component.execute(None, None)))


def test_values_are_taken_as_written(project_dir):
    os.environ.update(SHOP_HOST="from-template", SHOP_SECRET="s3cret")
    build_dbt_component(attributes(project_dir, profile_env={
        "DBT_SHOP_DATABASE": "007",
        "DBT_SHOP_HOST": "{{ env('SHOP_HOST') }}",
        "DBT_SHOP_PASSWORD": ExpandedEnvVar("SHOP_SECRET", prefix="<", postfix=">"),
        "DBT_SHOP_PORT": None,
    }))
    assert os.environ["DBT_SHOP_DATABASE"] == "007"
    assert os.environ["DBT_SHOP_HOST"] == "from-template"
    assert os.environ["DBT_SHOP_PASSWORD"] == "<s3cret>"
    assert "DBT_SHOP_PORT" not in os.environ


def test_nothing_is_set_when_it_is_left_out(project_dir):
    before = dict(os.environ)
    build_dbt_component(attributes(project_dir, profile_env=None))
    assert dict(os.environ) == before


# profile_env_placeholder ---------------------------------------------------------------------

def test_a_placeholder_stands_in_for_an_unset_reference_at_load(project_dir):
    component = build_dbt_component(
        attributes(project_dir, prepare_if_dev=False, profile_env_placeholder="unset")
    )
    assert os.environ["DBT_SHOP_PASSWORD"] == "unset"
    assert os.environ["DBT_SHOP_HOST"] == "warehouse"
    assert os.environ["DBT_SHOP_DATABASE"] == "lake"
    assert component.profile_env_placeholder == "unset"


def test_the_text_none_is_not_a_placeholder_because_dagster_renders_it_natively(project_dir):
    # Dagster renders every YAML string through Jinja's NativeTemplate: "None" arrives as None,
    # which means "no placeholder". The documented example is therefore plain text.
    component = build_dbt_component(
        attributes(project_dir, prepare_if_dev=False, profile_env_placeholder="None")
    )
    assert component.profile_env_placeholder is None
    assert "DBT_SHOP_PASSWORD" not in os.environ


def test_a_value_already_in_the_environment_is_kept_over_the_placeholder(project_dir):
    os.environ["DBT_SHOP_PASSWORD"] = "already"
    build_dbt_component(attributes(project_dir, prepare_if_dev=False, profile_env_placeholder="unset"))
    assert os.environ["DBT_SHOP_PASSWORD"] == "already"


def test_a_set_reference_beats_the_placeholder(project_dir):
    os.environ["SHOP_SECRET"] = "s3cret"
    build_dbt_component(attributes(project_dir, prepare_if_dev=False, profile_env_placeholder="unset"))
    assert os.environ["DBT_SHOP_PASSWORD"] == "s3cret"


def test_a_run_still_refuses_an_unset_reference_with_the_placeholder_on(project_dir):
    component = build_dbt_component(
        attributes(project_dir, prepare_if_dev=False, profile_env_placeholder="unset")
    )
    assert os.environ["DBT_SHOP_PASSWORD"] == "unset"
    with pytest.raises(ValueError, match="profile_env.DBT_SHOP_PASSWORD: .*SHOP_SECRET is not set"):
        next(iter(component.execute(None, None)))


@pytest.mark.parametrize("text", ["", "  "])
def test_an_empty_placeholder_is_refused(project_dir, text):
    with pytest.raises(ValueError, match="empty.*dbt reads an empty value as missing"):
        build_dbt_component(attributes(project_dir, prepare_if_dev=False, profile_env_placeholder=text))


def test_dbt_parse_needs_the_placeholder_when_the_reference_is_unset(project_dir):
    # `dbt parse` renders the profile and refuses an unset `user`, as an image build without secrets
    # does. (An unset password does not stop a parse, so the fixture's password cannot show this.)
    profile = project_dir / "profiles.yml"
    profile.write_text(profile.read_text().replace("user: u", "user: \"{{ env_var('DBT_SHOP_USER') }}\""))
    values = {**VALUES, "DBT_SHOP_USER": {"env": "SHOP_USER"}}
    os.environ.pop("SHOP_USER", None)
    os.environ["DAGSTER_IS_DEV_CLI"] = "1"
    with pytest.raises(Exception, match="Env var required but not provided: 'DBT_SHOP_USER'"):
        build_dbt_defs({**attributes(project_dir), "profile_env": values})
    defs = build_dbt_defs({**attributes(project_dir, profile_env_placeholder="unset"), "profile_env": values})
    assert os.environ["DBT_SHOP_USER"] == "unset"
    assert [k.to_user_string() for k in only_asset(defs).keys] == ["dbt/lake/marts/stg"]
