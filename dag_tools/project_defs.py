"""One module a code location points at, so a deployment needs no Python of its own.

    python_module: {module_name: dag_tools.project_defs, attribute: defs}
    env: DAG_TOOLS_PROJECT_ROOT=/opt/project

The root holds ``dg.toml`` (or ``pyproject.toml``) and the defs folder. ``defs`` loads that folder
after ``check_stage_names`` has refused a name two components both use.
"""
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

import dagster as dg

ROOT_VARIABLE = "DAG_TOOLS_PROJECT_ROOT"
_NEEDS_1_11 = (
    "dag_tools.project_defs needs Dagster 1.11 or newer; Dagster {version} is installed"
)


def _project_root() -> Path:
    raw = os.environ.get(ROOT_VARIABLE)
    if not raw:
        raise ValueError(f"{ROOT_VARIABLE} is not set; it names the directory that holds dg.toml and the defs folder")
    root = Path(raw)
    if not root.is_dir():
        raise ValueError(f"{ROOT_VARIABLE} is {raw!r}, which is not a directory")
    return root


def _put_on_path(root: Path) -> None:
    for entry in (root / "src", root):  # root ends up first, src second
        if entry.is_dir() and str(entry) not in sys.path:
            sys.path.insert(0, str(entry))


def _relative(tree: Any, path: Any) -> str:
    """A component's place under the defs folder, ``a/b[1]`` when its file holds several."""
    file_path = getattr(path, "file_path", None)
    if file_path is None:  # a synthetic location (the tree root) names no file
        return str(path)
    try:
        text = Path(file_path).relative_to(tree.defs_module_path).as_posix()
    except ValueError:
        text = str(file_path)
    key = getattr(path, "instance_key", None)
    return f"{text}[{key}]" if key is not None else text


def _loc(decl: Any) -> Any:
    """A decl's place in the tree. Dagster 1.13.30 renamed `path` to `loc`; older versions only have `path`."""
    return getattr(decl, "loc", None) or decl.path


def _of_type(tree: Any, kind: type) -> List[Tuple[str, Any]]:
    """``(path, component)`` for every component of ``kind``, in the order Dagster builds them."""
    found: List[Tuple[str, Any]] = []
    for decl in tree.find_root_decl().iterate_all_component_decls():
        component_type = decl.component_type
        if isinstance(component_type, type) and issubclass(component_type, kind):
            loc = _loc(decl)
            found.append((_relative(tree, loc), tree.load_component(loc)))
    return found


def _dlt_names(tree: Any) -> None:
    try:
        from dag_tools.components.dlt_pipeline.component import DltPipelineComponent, pipeline_name
    except ImportError:
        return
    owners: Dict[Any, Tuple[str, str]] = {}
    for path, component in _of_type(tree, DltPipelineComponent):
        for key, attributes in (component.pipelines or {}).items():
            name = pipeline_name(key, attributes or {})
            if not name:
                continue
            first_path, first_key = owners.setdefault(name, (path, key))
            if first_path != path:
                raise ValueError(
                    f"{first_path} (pipeline {first_key!r}) and {path} (pipeline {key!r}) are both "
                    f"named {name!r}. Two components with one pipeline name share dlt state. "
                    f"Give one of them a different `name:`."
                )


def _asset_keys(defs: dg.Definitions) -> List[Any]:
    keys: List[Any] = []
    for asset in defs.assets or []:
        if isinstance(asset, dg.AssetsDefinition):
            keys.extend(asset.keys)
        elif isinstance(asset, dg.AssetSpec):
            keys.append(asset.key)
    return keys


def _asset_names(tree: Any) -> None:
    try:  # not exported by Dagster; without it, Dagster's own duplicate-key refusal still applies
        from dagster.components.core.decl import PythonFileDecl
    except ImportError:
        return

    owners: Dict[Any, str] = {}
    for decl in tree.find_root_decl().iterate_all_component_decls():
        if isinstance(decl, PythonFileDecl) or any(True for _ in decl.iterate_child_component_decls()):
            continue
        loc = _loc(decl)
        path = _relative(tree, loc)
        for key in _asset_keys(tree.build_defs_at_path(loc)):
            first = owners.setdefault(key, path)
            if first != path:
                raise ValueError(
                    f"{first} and {path} both build the asset {key.to_user_string()!r}. "
                    f"Change a pipeline's `name:` or a table, or drop one of the two."
                )


def _job_names(tree: Any) -> None:
    try:
        from dagster.components.core.decl import PythonFileDecl
    except ImportError:
        return

    owners: Dict[str, Dict[str, str]] = {"job": {}, "schedule": {}}
    for decl in tree.find_root_decl().iterate_all_component_decls():
        if isinstance(decl, PythonFileDecl) or any(True for _ in decl.iterate_child_component_decls()):
            continue
        loc = _loc(decl)
        path = _relative(tree, loc)
        defs = tree.build_defs_at_path(loc)
        names = {
            "job": [job.name for job in defs.jobs or []],
            "schedule": [schedule.name for schedule in defs.schedules or []],
        }
        for kind, found in names.items():
            for name in found:
                first = owners[kind].setdefault(name, path)
                if first != path:
                    raise ValueError(
                        f"{first} and {path} both define the {kind} {name!r}. Dagster refuses a "
                        f"repeated {kind} name only when the code location loads, and without "
                        f"the files. Rename one of the two."
                    )


def check_stage_names(tree: Any) -> None:
    """Refuse a name that two components of ``tree`` both use, naming both.

    * A dlt pipeline name (``name:``, or the key) in two ``DltPipelineComponent`` files:
      they share dlt state. One component's own repeats are ``_claim_names``'.
    * An asset key built by two files of YAML components. Dagster refuses these too, but names
      only the key. Components written in Python files are not looked at.
    * A job name or a schedule name defined by two files of YAML components (two
      ``ScheduleComponent`` files, or one of them and a dlt pipeline's ``<pipeline>_job``).

    ``tree`` is a ``dagster.ComponentTree``. Definitions are built through ``tree``, which keeps them,
    so nothing is built twice.
    """
    _dlt_names(tree)
    _asset_names(tree)
    _job_names(tree)


def _check_sql_targets(defs: dg.Definitions) -> None:
    try:  # without the sql extra no SQL io manager can be among the resources
        from dag_tools.io_managers.sql import check_sql_targets
    except ImportError:
        return
    check_sql_targets(defs)


def _load() -> dg.Definitions:
    if not hasattr(dg, "load_from_defs_folder") or not hasattr(dg, "ComponentTree"):
        raise ValueError(_NEEDS_1_11.format(version=dg.__version__))
    root = _project_root()
    _put_on_path(root)
    try:
        tree = dg.ComponentTree.for_project(root)
    except dg.DagsterError as error:
        if "config file" not in str(error):
            raise
        raise ValueError(
            f"{ROOT_VARIABLE} is {str(root)!r}, and Dagster found no dg.toml or pyproject.toml "
            f"([tool.dg.project] with root_module) there or above it: {error}"
        ) from error
    check_stage_names(tree)
    defs = tree.build_defs()
    _check_sql_targets(defs)
    return defs


if hasattr(dg, "definitions"):
    @dg.definitions
    def defs() -> dg.Definitions:
        """The definitions of the project ``DAG_TOOLS_PROJECT_ROOT`` names."""
        return _load()
else:  # Dagster 1.10 has no @definitions; importing this module still works, loading it does not
    def defs() -> dg.Definitions:  # type: ignore[misc]
        raise ValueError(_NEEDS_1_11.format(version=dg.__version__))
