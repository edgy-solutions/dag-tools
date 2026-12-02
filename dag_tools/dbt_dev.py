"""Run the native dbt CLI for a ``CustomDbtProjectComponent`` described by its defs.yaml.

The component derives the variables ``profiles.yml`` reads (``profile_env``, and the ones a
``connection`` / ``io_manager`` reference gives under ``profile_env_prefix``) when Dagster
loads the code location. This builds the same variables through the component itself and
hands them to a ``dbt`` child process, so a hand-kept list of ``DBT_*`` lines in a ``.env``
is not needed. Dagster, dagster-dbt and dbt are imported lazily: ``[qual]`` installs none.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

from dag_tools.dev_defs import DefsError, DevContext, defs_root, env_ref_names, import_type, load_defs

_TYPE = "dag_tools.components.dbt_project.component.CustomDbtProjectComponent"


def _component_class(path: str, doc: Mapping[str, Any]) -> Any:
    try:
        from dag_tools.components.dbt_project.component import CustomDbtProjectComponent
    except ImportError as error:
        raise DefsError(f"`dagtools dbt` needs dagster-dbt and dbt: {error}") from error
    cls = import_type(path, doc.get("type"))
    if not (isinstance(cls, type) and issubclass(cls, CustomDbtProjectComponent)):
        raise DefsError(
            f"{path}: type {doc.get('type')!r} is not a CustomDbtProjectComponent ({_TYPE}); "
            f"`dagtools dbt` runs only that component"
        )
    return cls


def _read(path: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    doc, _names = load_defs(path)
    if not isinstance(doc, dict):
        raise DefsError(f"{path} is not a mapping")
    _component_class(path, doc)
    return doc, dict(doc.get("attributes") or {})


def dbt_env_vars(path: str, root: Optional[str] = None) -> List[str]:
    """The variables the YAML needs: ``profile_env``'s and the referenced setting's ``{env: NAME}``."""
    from dag_tools.components.dbt_project import connection as _connection
    from dag_tools.dev_defs import template_env_vars

    doc, attrs = _read(path)
    names = template_env_vars(Path(path).read_text(encoding="utf-8"))
    names += [n for n in env_ref_names(attrs.get("profile_env")) if n not in names]
    try:
        field = _connection.reference_field(attrs.get("connection"), attrs.get("io_manager"))
        if field is not None:
            context = DevContext(defs_root(path, root))
            derived = _connection.derive(
                field, attrs[field], attrs.get("profile_env_prefix") or "", context
            )
            for name in [*context.template_env, *env_ref_names(derived)]:
                if name not in names:
                    names.append(name)
    except ValueError as error:
        raise DefsError(f"{path}: {error}") from error
    return names


def _project_dirs(path: str, project: Any) -> Tuple[Path, Path]:
    base = Path(path).resolve().parent
    if isinstance(project, str):
        project_dir, profiles_dir = project, project
    elif isinstance(project, Mapping) and project.get("project_dir"):
        project_dir = project["project_dir"]
        profiles_dir = project.get("profiles_dir") or project_dir
    else:
        raise DefsError(f"{path}: attributes.project must name the dbt project (a path, or project_dir)")
    return base / project_dir, base / profiles_dir


def dbt_environment(path: str, root: Optional[str] = None) -> Tuple[Dict[str, str], Path]:
    """``(environment for the dbt child, project directory)``.

    The component derives and sets its variables in this process; they are copied out and
    this process's environment is put back, so only the child gets them.
    """
    from dag_tools.components.dbt_project.component import _anchored

    doc, attrs = _read(path)
    attrs = {k: v for k, v in attrs.items() if v is not None}
    project_dir, profiles_dir = _project_dirs(path, attrs.get("project"))
    attrs["project"] = _anchored(attrs["project"], Path(path).resolve().parent)
    cls = _component_class(path, doc)
    before = dict(os.environ)
    try:
        component = cls.resolve_from_dict(attrs)
        if component._reference_field is not None:
            component._derive(DevContext(defs_root(path, root)))
        component._set_profile_env(strict=True)
        child = dict(os.environ)
    except DefsError:
        raise
    except Exception as error:
        raise DefsError(f"{path}: {error}") from error
    finally:
        os.environ.clear()
        os.environ.update(before)
    child["DBT_PROJECT_DIR"] = str(project_dir)
    child["DBT_PROFILES_DIR"] = str(profiles_dir)
    return child, project_dir


def find_dbt() -> str:
    names = ("dbt.exe", "dbt.cmd", "dbt") if os.name == "nt" else ("dbt",)
    here = Path(sys.executable).parent
    for folder in (here, here / "Scripts", here / "bin"):
        for name in names:
            if (folder / name).is_file():
                return str(folder / name)
    found = shutil.which("dbt")
    if not found:
        raise DefsError("the `dbt` executable is not installed next to this Python or on PATH")
    return found


def run_dbt(path: str, args: List[str], root: Optional[str] = None) -> int:
    """Run ``dbt <args>`` for the project the YAML names; the exit code is dbt's."""
    env, project_dir = dbt_environment(path, root)
    if not project_dir.is_dir():
        raise DefsError(f"{path}: the dbt project folder {project_dir} does not exist")
    return subprocess.run([find_dbt(), *args], cwd=project_dir, env=env).returncode
