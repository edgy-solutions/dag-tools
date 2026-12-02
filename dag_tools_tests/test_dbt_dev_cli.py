"""`dagtools dbt`: the variables a dbt component's YAML derives, handed to the native dbt CLI."""
from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path
from typing import Any, Dict, Iterator, List

import pytest

pytest.importorskip("yaml")
pytest.importorskip("typer")
pytest.importorskip("dagster_dbt")
pytest.importorskip("dbt.adapters.postgres")

import yaml  # noqa: E402
from typer.testing import CliRunner  # noqa: E402

from dag_tools.qual.cli import app  # noqa: E402

CONNECTIONS = {
    "type": "dag_tools.ConnectionsComponent",
    "attributes": {
        "connections": {"warehouse_pg": {
            "protocol": "postgresql", "host": "warehouse", "port": 5432, "database": "lake",
            "username": {"env": "PROJ_USER"}, "password": {"env": "PROJ_SECRET"},
        }},
    },
}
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
      schema: "{{ env_var('DBT_PROJ_SCHEMA') }}"
      threads: 1
""",
    "models/stg.sql": "select 1 as id",
}
DBT_TYPE = "dag_tools.CustomDbtProjectComponent"


def _dbt_defs(**extra: Any) -> Dict[str, Any]:
    return {
        "type": DBT_TYPE,
        "attributes": {
            "project": "dbt",
            "profile_env": {"DBT_PROJ_SCHEMA": {"env": "PROJ_SCHEMA"}},
            "connection": {"component": "connections", "name": "warehouse_pg"},
            "profile_env_prefix": "DBT_PROJ",
            **extra,
        },
    }


@pytest.fixture(autouse=True)
def _environment() -> Iterator[None]:
    before = dict(os.environ)
    for name in os.environ.copy():
        if name.startswith(("DBT_", "PROJ_")):
            del os.environ[name]
    os.environ["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{before.get('PATH', '')}"
    os.environ.update(PROJ_USER="svc", PROJ_SECRET="s3cret", PROJ_SCHEMA="marts")
    yield
    os.environ.clear()
    os.environ.update(before)


@pytest.fixture
def defs(tmp_path: Path) -> Path:
    if not shutil.which("dbt"):
        pytest.skip("the dbt CLI is not installed next to this interpreter")
    root = tmp_path / "defs"
    for name, doc in (("connections", CONNECTIONS), ("proj", _dbt_defs())):
        (root / name).mkdir(parents=True)
        (root / name / "defs.yaml").write_text(yaml.safe_dump(doc))
    for name, text in FILES.items():
        (root / "proj" / "dbt" / name).parent.mkdir(parents=True, exist_ok=True)
        (root / "proj" / "dbt" / name).write_text(text)
    return root


def _file(defs: Path) -> str:
    return str(defs / "proj" / "defs.yaml")


def _invoke(*args: str) -> Any:
    return CliRunner().invoke(app, list(args))


def _lines(output: str) -> List[List[str]]:
    return sorted(ln.split() for ln in output.splitlines() if ln.startswith("  "))


def test_env_lists_the_profile_and_connection_variables(defs: Path) -> None:
    result = _invoke("dbt", "env", "--defs", _file(defs))
    assert result.exit_code == 0, result.output
    assert _lines(result.output) == sorted([
        ["set", "PROJ_SCHEMA"], ["set", "PROJ_USER"], ["set", "PROJ_SECRET"],
    ])


def test_env_exits_1_when_one_is_unset(defs: Path) -> None:
    del os.environ["PROJ_SECRET"]
    result = _invoke("dbt", "env", "--defs", _file(defs))
    assert result.exit_code == 1, result.output
    assert ["MISSING", "PROJ_SECRET"] in _lines(result.output)


def test_run_parses_with_variables_only_the_connection_provides(defs: Path) -> None:
    result = _invoke("dbt", "run", "--defs", _file(defs), "--", "parse")
    assert result.exit_code == 0, result.output
    assert (defs / "proj" / "dbt" / "target" / "manifest.json").exists()
    # Only the child got them.
    assert not [n for n in os.environ if n.startswith("DBT_PROJ")]
    assert "s3cret" not in result.output


def test_a_failing_dbt_fails_the_command(defs: Path) -> None:
    (defs / "proj" / "dbt" / "models" / "bad.sql").write_text("select {{ nope(")
    result = _invoke("dbt", "run", "--defs", _file(defs), "--", "parse")
    assert result.exit_code != 0


def test_an_unset_secret_is_refused_by_name_and_runs_no_dbt(
    defs: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import dag_tools.dbt_dev as module

    del os.environ["PROJ_SECRET"]
    monkeypatch.setattr(module.subprocess, "run", lambda *a, **k: pytest.fail("dbt was started"))
    result = _invoke("dbt", "run", "--defs", _file(defs), "--", "parse")
    assert result.exit_code == 2
    assert "PROJ_SECRET" in result.output


def test_an_env_file_fills_a_variable_but_never_overrides(defs: Path, tmp_path: Path) -> None:
    pytest.importorskip("dotenv")
    del os.environ["PROJ_SECRET"]
    env_file = tmp_path / "dev.env"
    env_file.write_text("PROJ_SECRET=from-file\nPROJ_USER=from-file\n")
    result = _invoke("dbt", "env", "--defs", _file(defs), "--env-file", str(env_file))
    assert result.exit_code == 0, result.output
    assert os.environ["PROJ_SECRET"] == "from-file"
    assert os.environ["PROJ_USER"] == "svc"  # already set


def test_run_loads_the_env_file_too(defs: Path, tmp_path: Path) -> None:
    pytest.importorskip("dotenv")
    del os.environ["PROJ_SECRET"]
    env_file = tmp_path / "dev.env"
    env_file.write_text("PROJ_SECRET=from-file\n")
    result = _invoke("dbt", "run", "--defs", _file(defs), "--env-file", str(env_file), "--", "parse")
    assert result.exit_code == 0, result.output


def test_a_component_that_is_not_a_dbt_component_is_refused_by_type(defs: Path) -> None:
    (defs / "other").mkdir()
    (defs / "other" / "defs.yaml").write_text(yaml.safe_dump(CONNECTIONS))
    for command in (("env",), ("run", "--", "parse")):
        result = _invoke("dbt", command[0], "--defs", str(defs / "other" / "defs.yaml"), *command[1:])
        assert result.exit_code == 2
        assert "dag_tools.ConnectionsComponent" in result.output
        assert "CustomDbtProjectComponent" in result.output


def test_a_loose_file_needs_the_defs_root_when_it_names_a_component(defs: Path, tmp_path: Path) -> None:
    loose = tmp_path / "loose" / "defs.yaml"
    loose.parent.mkdir()
    loose.write_text((defs / "proj" / "defs.yaml").read_text())
    shutil.copytree(defs / "proj" / "dbt", loose.parent / "dbt")
    result = _invoke("dbt", "env", "--defs", str(loose))
    assert result.exit_code == 2 and "--defs-root" in result.output
    result = _invoke("dbt", "env", "--defs", str(loose), "--defs-root", str(defs))
    assert result.exit_code == 0, result.output


def test_a_component_without_references_runs_from_profile_env_alone(tmp_path: Path) -> None:
    if not shutil.which("dbt"):
        pytest.skip("the dbt CLI is not installed next to this interpreter")
    root = tmp_path / "proj"
    for name, text in FILES.items():
        (root / "dbt" / name).parent.mkdir(parents=True, exist_ok=True)
        (root / "dbt" / name).write_text(text)
    doc = _dbt_defs()
    for key in ("connection", "profile_env_prefix"):
        del doc["attributes"][key]
    doc["attributes"]["profile_env"] = {
        "DBT_PROJ_HOST": "h", "DBT_PROJ_PORT": "5432", "DBT_PROJ_USERNAME": {"env": "PROJ_USER"},
        "DBT_PROJ_PASSWORD": {"env": "PROJ_SECRET"}, "DBT_PROJ_DATABASE": "d",
        "DBT_PROJ_SCHEMA": {"env": "PROJ_SCHEMA"},
    }
    (root / "defs.yaml").write_text(yaml.safe_dump(doc))
    result = _invoke("dbt", "run", "--defs", str(root / "defs.yaml"), "--", "parse")
    assert result.exit_code == 0, result.output
