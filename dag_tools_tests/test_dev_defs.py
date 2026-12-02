"""The shared defs.yaml reader: env templates, the defs root, the load context, .env files."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("yaml")

from dag_tools.dev_defs import (  # noqa: E402
    DefsError,
    DevContext,
    defs_root,
    load_defs,
    load_env_file,
    referenced_env_vars,
    render,
)

FORMS = [
    "{{ env.A_VAR }}",
    "{{env.A_VAR}}",
    "{{ env('A_VAR') }}",
    '{{ env("A_VAR") }}',
    "{{ env['A_VAR'] }}",
    '{{ env["A_VAR"] }}',
]


@pytest.mark.parametrize("form", FORMS)
def test_every_env_form_renders(form: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("A_VAR", "value")
    assert render(f"x: {form}\n", "f.yaml") == "x: value\n"


@pytest.mark.parametrize("form", FORMS)
def test_an_unset_variable_renders_empty(form: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("A_VAR", raising=False)
    assert render(f"x: {form}\n", "f.yaml") == "x: \n"


@pytest.mark.parametrize(
    "template",
    ["{{ 1 + 1 }}", "{{ env.A | upper }}", "{{ env('A') | int }}", "{% if x %}{{ env }}", "{{ env[A] }}"],
)
def test_other_templating_is_refused_with_its_line(template: str) -> None:
    with pytest.raises(DefsError, match=r"f\.yaml:3 uses templating beyond"):
        render(f"a: 1\nb: 2\nc: {template}\n", "f.yaml")


def test_referenced_env_vars_finds_every_form() -> None:
    raw = (
        "a: '{{ env.ONE }}'\nb: \"{{ env('TWO') }}\"\nc: '{{ env[\"THREE\"] }}'\n"
        "d: {env: FOUR}\ne: [{env: FIVE}, '{{ env.ONE }}']\n"
    )
    assert referenced_env_vars(raw) == ["ONE", "TWO", "THREE", "FOUR", "FIVE"]


def test_load_defs_returns_the_document_and_the_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("K", "v")
    file = tmp_path / "defs.yaml"
    file.write_text("a: \"{{ env('K') }}\"\nb: {env: Z}\n")
    doc, names = load_defs(file)
    assert doc == {"a": "v", "b": {"env": "Z"}}
    assert names == ["K", "Z"]


# defs root ----------------------------------------------------------------------------------

def test_the_root_is_the_nearest_defs_ancestor(tmp_path: Path) -> None:
    file = tmp_path / "defs" / "stage" / "ingest" / "defs.yaml"
    file.parent.mkdir(parents=True)
    file.write_text("{}")
    assert defs_root(file) == (tmp_path / "defs").resolve()


def test_the_nearest_of_two_defs_folders_wins(tmp_path: Path) -> None:
    file = tmp_path / "defs" / "x" / "defs" / "y" / "defs.yaml"
    file.parent.mkdir(parents=True)
    assert defs_root(file) == (tmp_path / "defs" / "x" / "defs").resolve()


def test_an_explicit_root_wins(tmp_path: Path) -> None:
    file = tmp_path / "defs" / "a" / "defs.yaml"
    assert defs_root(file, tmp_path / "elsewhere") == tmp_path / "elsewhere"


def test_no_root_is_refused_naming_the_option(tmp_path: Path) -> None:
    file = tmp_path / "loose" / "defs.yaml"
    file.parent.mkdir()
    with pytest.raises(DefsError, match=r"defs\.yaml.*--defs-root"):
        defs_root(file)


# load context ----------------------------------------------------------------------------------

CONNECTIONS = """\
type: dag_tools.components.connections.component.ConnectionsComponent
attributes:
  connections:
    pg:
      protocol: postgresql
      host: "{{ env('DEV_HOST') }}"
      username: {env: DEV_USER}
"""


def _tree(tmp_path: Path, **components: str) -> Path:
    root = tmp_path / "defs"
    for name, text in components.items():
        (root / name).mkdir(parents=True)
        (root / name / "defs.yaml").write_text(text)
    return root


def test_it_builds_a_connections_component(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("dagster")
    monkeypatch.setenv("DEV_HOST", "db.local")
    context = DevContext(_tree(tmp_path, connections=CONNECTIONS))
    other: Any = context.load_component("connections")
    from dag_tools.components.connections import ConnectionsComponent

    assert isinstance(other, ConnectionsComponent)
    assert other.connection_config("pg") == {
        "protocol": "postgresql", "host": "db.local", "username": {"env": "DEV_USER"},
    }
    assert context.load_component("connections") is other  # read once
    assert context.template_env == ["DEV_HOST"]


def test_a_short_dag_tools_type_resolves(tmp_path: Path) -> None:
    pytest.importorskip("dagster")
    text = CONNECTIONS.replace("dag_tools.components.connections.component.ConnectionsComponent", "dag_tools.ConnectionsComponent")
    other = DevContext(_tree(tmp_path, connections=text)).load_component("connections")
    assert type(other).__name__ == "ConnectionsComponent"


def test_a_missing_folder_is_refused_by_path(tmp_path: Path) -> None:
    with pytest.raises(DefsError, match=r"component 'nope'.*no folder"):
        DevContext(_tree(tmp_path)).load_component("nope")


def test_a_missing_file_is_refused_by_path(tmp_path: Path) -> None:
    root = _tree(tmp_path)
    (root / "empty").mkdir(parents=True)
    with pytest.raises(DefsError, match=r"component 'empty'.*no defs\.yaml"):
        DevContext(root).load_component("empty")


def test_an_unknown_type_is_refused_by_path(tmp_path: Path) -> None:
    root = _tree(tmp_path, odd="type: dag_tools.NoSuchComponent\nattributes: {}\n")
    with pytest.raises(DefsError, match=r"component 'odd'.*NoSuchComponent"):
        DevContext(root).load_component("odd")


def test_a_type_that_cannot_be_imported_is_refused_by_path(tmp_path: Path) -> None:
    root = _tree(tmp_path, odd="type: no_such_package.mod.Thing\nattributes: {}\n")
    with pytest.raises(DefsError, match=r"component 'odd'.*no_such_package"):
        DevContext(root).load_component("odd")


# .env ---------------------------------------------------------------------------------------

def test_an_env_file_fills_but_never_overrides(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("dotenv")
    monkeypatch.setenv("KEPT", "from-shell")
    monkeypatch.delenv("FILLED", raising=False)
    file = tmp_path / "my.env"
    file.write_text("KEPT=from-file\nFILLED=from-file\n")
    assert load_env_file(file) == file
    import os

    assert (os.environ["KEPT"], os.environ["FILLED"]) == ("from-shell", "from-file")
    monkeypatch.delenv("FILLED")


def test_the_default_env_file_is_the_one_in_the_current_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("dotenv")
    monkeypatch.chdir(tmp_path)
    assert load_env_file() is None
    (tmp_path / ".env").write_text("DEV_DEFAULT_ENV=1\n")
    monkeypatch.delenv("DEV_DEFAULT_ENV", raising=False)
    assert load_env_file() == Path(".env")
    import os

    assert os.environ["DEV_DEFAULT_ENV"] == "1"
    monkeypatch.delenv("DEV_DEFAULT_ENV")


def test_an_explicit_missing_env_file_is_refused(tmp_path: Path) -> None:
    with pytest.raises(DefsError, match="--env-file .*nope.env"):
        load_env_file(tmp_path / "nope.env")
