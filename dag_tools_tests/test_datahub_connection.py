"""`datahub_config.connection`: DataHub's server and token come from a connections file."""
from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Tuple

import dagster as dg
import pytest
import yaml

pytest.importorskip("dagster_dbt")
pytest.importorskip("dbt.adapters.postgres")

from dag_tools.components.connections import ConnectionsComponent  # noqa: E402
from dag_tools.components.dbt_project import (  # noqa: E402
    CustomDbtProjectComponent,
    build_dbt_component,
)
from dag_tools_tests.test_dbt_connection import FILES, _Context, attributes  # noqa: E402

CONNECTIONS = """
connections:
  catalog:
    protocol: https
    server: {env: DH_TEST_URL}
    token: {env: DH_TEST_TOKEN}
  server_only:
    server: http://gms:8080
  odd:
    server: http://gms:8080
    database: lake
"""
REF = {"component": "connections", "name": "catalog"}


@pytest.fixture(autouse=True)
def _environment() -> Iterator[None]:
    before = dict(os.environ)
    for name in ("DH_TEST_URL", "DH_TEST_TOKEN", "DATAHUB_TOKEN"):
        os.environ.pop(name, None)
    os.environ["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{before.get('PATH', '')}"
    yield
    os.environ.clear()
    os.environ.update(before)


@pytest.fixture
def project_dir(tmp_path: Path) -> Path:
    if not shutil.which("dbt"):
        pytest.skip("the dbt CLI is not installed next to this interpreter")
    project = tmp_path / "project"
    for name, text in FILES.items():
        (project / name).parent.mkdir(parents=True, exist_ok=True)
        (project / name).write_text(text)
    return project


def _connections() -> ConnectionsComponent:
    return ConnectionsComponent.resolve_from_yaml(CONNECTIONS)


def _load_dbt(
    project_dir: Path, datahub_config: Any, loaded: Any = "default", can_load: bool = True
) -> CustomDbtProjectComponent:
    context = _Context(_connections() if loaded == "default" else loaded, can_load)
    model = CustomDbtProjectComponent.get_model_cls()(
        **attributes(project_dir, datahub_config=datahub_config)
    )
    return CustomDbtProjectComponent.load(model, context)  # type: ignore[arg-type]


class _Log:
    def __init__(self) -> None:
        self.errors: List[str] = []

    def info(self, message: str) -> None:
        pass

    def error(self, message: str) -> None:
        self.errors.append(message)


def _publish_raw(
    component: CustomDbtProjectComponent, run_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> Tuple[str, Dict[str, str], List[str]]:
    """Run the publish step with the CLI stubbed: the recipe file's text, the CLI's environment
    and the errors it logged. The text is empty and the environment too if the CLI never ran."""
    from dag_tools.components.dbt_project import component as module

    seen: Dict[str, Dict[str, str]] = {"env": {}}

    class _FakePopen:
        def __init__(self, cmd: Any, cwd: Any = None, env: Any = None, **kwargs: Any) -> None:
            seen["env"] = dict(env or {})
            self.returncode = 0

        def communicate(self) -> Any:
            return (b"", None)

    monkeypatch.setattr(module, "Popen", _FakePopen)
    run_dir.mkdir(parents=True, exist_ok=True)
    log = _Log()
    component._publish_to_datahub(run_dir, SimpleNamespace(log=log), "postgres")  # type: ignore[arg-type]
    recipe_path = run_dir / "recipe.yaml"
    text = recipe_path.read_text() if recipe_path.exists() else ""
    return text, seen["env"], log.errors


def _publish(
    component: CustomDbtProjectComponent, run_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> Tuple[Dict[str, Any], List[str]]:
    """Run the publish step with the CLI stubbed; the recipe as the CLI reads it, and the errors.

    The recipe is resolved against the CLI's environment by DataHub's own loader, as
    `datahub ingest -c` does, so a value the recipe names by variable is the value the CLI sees.
    """
    from datahub.configuration.config_loader import resolve_env_variables

    text, env, errors = _publish_raw(component, run_dir, monkeypatch)
    recipe = yaml.safe_load(text) if text else {}
    return (resolve_env_variables(recipe, environ=env) if recipe else {}), errors


# dbt -------------------------------------------------------------------------------------

def test_dbt_the_server_and_token_reach_the_sink_and_are_read_at_use(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    component = _load_dbt(project_dir, {"connection": REF})  # nothing is set at load
    monkeypatch.setenv("DH_TEST_URL", "http://gms:8080")
    monkeypatch.setenv("DH_TEST_TOKEN", "pat-1")
    recipe, errors = _publish(component, tmp_path / "run", monkeypatch)
    assert recipe["sink"]["config"] == {"server": "http://gms:8080", "token": "pat-1"}
    assert errors == []


def test_dbt_other_datahub_config_keys_are_kept(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ref = {"component": "connections", "name": "server_only"}
    component = _load_dbt(project_dir, {"connection": ref, "token": "pat-written"})
    recipe, _ = _publish(component, tmp_path / "run", monkeypatch)
    assert recipe["sink"]["config"] == {"server": "http://gms:8080", "token": "pat-written"}


def test_dbt_an_unset_server_fails_the_publish_naming_the_variable(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    component = _load_dbt(project_dir, {"connection": REF})
    recipe, errors = _publish(component, tmp_path / "run", monkeypatch)
    assert recipe == {}  # nothing was sent to localhost
    # _publish_to_datahub logs every failure and carries on, as it does for an outage
    assert len(errors) == 1 and "DH_TEST_URL" in errors[0]


def test_dbt_an_unset_token_falls_back_to_the_standard_variable(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    component = _load_dbt(project_dir, {"connection": REF})
    monkeypatch.setenv("DH_TEST_URL", "http://gms:8080")
    monkeypatch.setenv("DATAHUB_TOKEN", "pat-standard")
    recipe, _ = _publish(component, tmp_path / "run", monkeypatch)
    assert recipe["sink"]["config"]["token"] == "pat-standard"


def test_dbt_the_token_is_never_written_to_the_recipe_file(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    component = _load_dbt(project_dir, {"connection": REF})
    monkeypatch.setenv("DH_TEST_URL", "http://gms:8080")
    monkeypatch.setenv("DH_TEST_TOKEN", "pat-kept-off-disk")
    text, env, _ = _publish_raw(component, tmp_path / "run", monkeypatch)
    assert "pat-kept-off-disk" not in text
    assert yaml.safe_load(text)["sink"]["config"]["token"] == "${DAG_TOOLS_DATAHUB_SINK_TOKEN}"
    assert env["DAG_TOOLS_DATAHUB_SINK_TOKEN"] == "pat-kept-off-disk"


def test_dbt_no_token_puts_no_token_in_the_recipe_or_the_environment(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DATAHUB_TOKEN", raising=False)
    component = _load_dbt(project_dir, {"server": "http://gms:8080"})
    text, env, _ = _publish_raw(component, tmp_path / "run", monkeypatch)
    assert "token" not in yaml.safe_load(text)["sink"]["config"]
    assert "DAG_TOOLS_DATAHUB_SINK_TOKEN" not in env


def test_dbt_the_cli_runs_with_telemetry_off(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DATAHUB_TELEMETRY_ENABLED", raising=False)
    component = _load_dbt(project_dir, {"server": "http://gms:8080"})
    _, env, _ = _publish_raw(component, tmp_path / "run", monkeypatch)
    assert env["DATAHUB_TELEMETRY_ENABLED"] == "false"
    assert "DATAHUB_TELEMETRY_ENABLED" not in os.environ  # this process is left as it was


def test_dbt_an_operators_telemetry_setting_is_kept(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATAHUB_TELEMETRY_ENABLED", "true")
    component = _load_dbt(project_dir, {"server": "http://gms:8080"})
    _, env, _ = _publish_raw(component, tmp_path / "run", monkeypatch)
    assert env["DATAHUB_TELEMETRY_ENABLED"] == "true"


def test_dbt_freshness_raise_on_error_is_read_from_yaml_and_defaults_to_true(
    project_dir: Path,
) -> None:
    context = _Context(_connections(), True)
    model_cls = CustomDbtProjectComponent.get_model_cls()
    default = CustomDbtProjectComponent.load(
        model_cls(**attributes(project_dir, datahub_config={"server": "http://gms:8080"})),
        context,  # type: ignore[arg-type]
    )
    assert default.freshness_raise_on_error is True
    opted_out = CustomDbtProjectComponent.load(
        model_cls(
            **attributes(
                project_dir,
                datahub_config={"server": "http://gms:8080"},
                freshness_raise_on_error=False,
            )
        ),
        context,  # type: ignore[arg-type]
    )
    assert opted_out.freshness_raise_on_error is False


def test_dbt_a_written_server_still_defaults_to_localhost(
    project_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    component = _load_dbt(project_dir, {"token": "pat"})
    recipe, _ = _publish(component, tmp_path / "run", monkeypatch)
    assert recipe["sink"]["config"]["server"] == "http://localhost:8080"


def _refused(match: str, project_dir: Path, datahub_config: Any, **kwargs: Any) -> None:
    with pytest.raises(ValueError, match=match):
        _load_dbt(project_dir, datahub_config, **kwargs)


@pytest.mark.parametrize("bad", [
    "connections", {"component": "connections"}, {"component": "c", "name": "n", "x": 1}, {"component": 1, "name": "n"},
])
def test_dbt_a_reference_of_another_shape_is_refused_naming_the_field(project_dir: Path, bad: Any) -> None:
    _refused(r"datahub_config\.connection: expected", project_dir, {"connection": bad})


def test_dbt_a_target_that_is_not_a_connections_component_is_refused(project_dir: Path) -> None:
    _refused("this is a object, not a ConnectionsComponent", project_dir, {"connection": REF}, loaded=object())


def test_dbt_an_unknown_name_is_refused_with_the_available_ones(project_dir: Path) -> None:
    ref = {"component": "connections", "name": "nope"}
    _refused(r"unknown connection 'nope'; available: \['catalog'", project_dir, {"connection": ref})


def test_dbt_another_key_in_the_connection_is_refused_naming_it(project_dir: Path) -> None:
    ref = {"component": "connections", "name": "odd"}
    _refused(r"\['database'\]", project_dir, {"connection": ref})


def test_dbt_a_key_written_in_both_places_is_refused_naming_it(project_dir: Path) -> None:
    _refused(r"also writes \['token'\]", project_dir, {"connection": REF, "token": "pat"})


def test_dbt_a_hand_built_component_with_a_reference_is_refused_by_name(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=r"datahub_config\.connection names another component"):
        build_dbt_component({"project": str(project_dir), "datahub_config": {"connection": REF}})
    component = CustomDbtProjectComponent.__new__(CustomDbtProjectComponent)
    component.datahub_config = {"connection": REF}
    with pytest.raises(ValueError, match=r"datahub_config\.connection names another component"):
        component.build_defs(None)


def test_dbt_on_dagster_1_10_the_reference_is_refused_by_name(project_dir: Path) -> None:
    with pytest.raises(ValueError, match=rf"needs Dagster 1\.12\.3 or newer; Dagster {dg.__version__} is installed"):
        # Dagster 1.10 has no `load_component`; on 1.13 `load` reads the attribute, so ask `_derive_datahub`.
        component = CustomDbtProjectComponent.resolve_from_dict(
            attributes(project_dir, datahub_config={"connection": REF})
        )
        component._derive_datahub(_Context(can_load=False))


# lineage ---------------------------------------------------------------------------------

def _lineage(monkeypatch: pytest.MonkeyPatch, datahub_config: Any, can_load: bool = True) -> Any:
    """The client config the sensor is built with."""
    pytest.importorskip("datahub_dagster_plugin")
    from dag_tools.components.datahub_lineage import component as module

    built: List[Any] = []
    monkeypatch.setattr(module, "_make_datahub_sensor", lambda **kw: built.append(kw["config"]) or object())
    monkeypatch.setattr(module.dg, "Definitions", lambda **kw: SimpleNamespace(**kw))
    context = _Context(_connections(), can_load)
    module.DatahubLineageComponent(datahub_config=datahub_config).build_defs(context)  # type: ignore[arg-type]
    return built[0].datahub_client_config


def test_lineage_the_server_and_token_reach_the_client_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DH_TEST_URL", "http://gms:8080")
    monkeypatch.setenv("DH_TEST_TOKEN", "pat-1")
    client = _lineage(monkeypatch, {"connection": REF})
    assert (client.server, client.token) == ("http://gms:8080", "pat-1")


def test_lineage_an_unset_token_falls_back_to_the_standard_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DH_TEST_URL", "http://gms:8080")
    monkeypatch.setenv("DATAHUB_TOKEN", "pat-standard")
    assert _lineage(monkeypatch, {"connection": REF}).token == "pat-standard"


def test_lineage_an_unset_server_builds_as_an_unset_value_does_today(monkeypatch: pytest.MonkeyPatch) -> None:
    """No refusal for a missing secret: the deployment still loads."""
    assert _lineage(monkeypatch, {"connection": REF}).token is None


@pytest.mark.parametrize("config, match", [
    ({"connection": "catalog"}, r"datahub_config\.connection: expected"),
    ({"connection": {"component": "connections", "name": "nope"}}, "unknown connection 'nope'"),
    ({"connection": {"component": "connections", "name": "odd"}}, r"\['database'\]"),
    ({"connection": REF, "server": "http://other"}, r"also writes \['server'\]"),
])
def test_lineage_refusals_name_the_problem(monkeypatch: pytest.MonkeyPatch, config: Any, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        _lineage(monkeypatch, config)


def test_lineage_a_hand_built_component_with_a_reference_is_refused_by_name() -> None:
    from dag_tools.components.datahub_lineage.component import DatahubLineageComponent

    component = DatahubLineageComponent(datahub_config={"connection": REF})
    with pytest.raises(ValueError, match=r"datahub_config\.connection names another component"):
        component.build_defs(None)  # type: ignore[arg-type]


def test_lineage_on_dagster_1_10_the_reference_is_refused_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match=rf"needs Dagster 1\.12\.3 or newer; Dagster {dg.__version__} is installed"):
        _lineage(monkeypatch, {"connection": REF}, can_load=False)
