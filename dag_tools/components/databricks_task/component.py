"""``DatabricksTaskComponent``: Databricks notebooks and other tasks as Dagster assets.

Each entry is one asset, materialized by a one-time Databricks run. Notebooks, Python
scripts and wheels run in a Dagster Pipes session, so they can report metadata and logs.
"""
import copy
import os
import re
from typing import TYPE_CHECKING, Annotated, Any, Dict, List, Mapping, Optional

import dagster as dg
from dagster.components import Component, ComponentLoadContext, ResolutionContext
from dagster.components.resolved.base import Resolvable
from dagster.components.resolved.core_models import OpSpec, ResolvedAssetSpec
from dagster.components.resolved.model import Model, Resolver

from dag_tools.components.databricks_task.pipes import PIPES_TASKS
from dag_tools.components.databricks_task.runner import run_task, run_task_with_pipes
from dag_tools.utils.env import ExpandedEnvVar

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

_ENV_REF_KEYS = frozenset({"env", "prefix", "postfix"})
_CLUSTER_KEYS = frozenset({"existing_cluster_id", "new_cluster"})
_CLUSTER_TASKS = (*PIPES_TASKS, "spark_jar_task")
_MAX_KINDS = 3
PIPES_LIBRARY: Dict[str, Any] = {"pypi": {"package": "dagster-pipes"}}


def _as_written(context: ResolutionContext, value: Any) -> Any:
    """Resolve templates and nothing else.

    Dagster reads every string as a Python literal where it can, so ``"3"`` would reach
    the API as a number and ``"1.10"`` as ``1.1``.
    """
    if isinstance(value, str):
        return context.resolve_value(value) if "{{" in value or "{%" in value else value
    if isinstance(value, Mapping):
        return {k: _as_written(context, v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_as_written(context, v) for v in value]
    return value


Settings = Annotated[Dict[str, Any], Resolver(_as_written, model_field_type=Dict[str, Any])]
Libraries = Annotated[
    Optional[List[Dict[str, Any]]],
    Resolver(_as_written, model_field_type=Optional[List[Dict[str, Any]]]),
]


class DatabricksTask(Model, Resolvable):
    """One Databricks task and the asset it materializes."""

    asset: ResolvedAssetSpec
    """The asset: `key`, `deps`, `kinds`, `group_name`, ... The kind `databricks` is added."""

    notebook_path: Optional[str] = None
    """The notebook to run. Any other kind of task is spelled out in `task`."""

    parameters: Settings = {}
    """The notebook's widget values."""

    cluster_id: Optional[str] = None
    """Overrides the component's."""

    libraries: Libraries = None
    """Overrides the component's."""

    extras: Settings = {}
    """Made available to the code through Pipes."""

    task: Settings = {}
    """Anything else the Jobs API takes for a task, in its own words: `spark_python_task`,
    `new_cluster`, `environment_key`, `timeout_seconds`, ..."""

    submit: Settings = {}
    """What the Jobs API takes for the run: `environments`, `access_control_list`, ...
    Added to the component's."""

    op: Optional[OpSpec] = None
    """`name`, `tags`, `backfill_policy`, and the `description` and `pool` later Dagsters add."""


class DatabricksTaskComponent(Component, Resolvable, Model):
    """Materialize assets with Databricks notebooks, scripts and other tasks."""

    tasks: List[DatabricksTask]

    workspace: Settings = {}
    """`WorkspaceClient` arguments (`host`, `token`, `client_id`, `profile`, ...). A value of
    `{env: NAME}` is read when a run starts. Left out, the SDK finds its own login."""

    cluster_id: Optional[str] = None
    """The running cluster tasks use, unless they say otherwise."""

    libraries: Libraries = None
    """Libraries for tasks on a cluster; `dagster-pipes` when not set."""

    pipes_root: Optional[str] = "dbfs:/tmp"
    """Where Pipes exchanges files: `dbfs:/...`, or `/Volumes/...` for a Unity Catalog volume.
    Null runs every task without Pipes."""

    include_stdio: bool = False
    """Send the code's output through Pipes into the run's own."""

    submit: Settings = {}
    """What the Jobs API takes for a run, for every task."""

    poll_interval: float = 5
    """Seconds between looks at a run, and at its messages."""

    def build_defs(self, context: Optional[ComponentLoadContext]) -> dg.Definitions:
        """``context`` may be ``None``, for a hand-written ``Definitions``."""
        if self.poll_interval <= 0:
            raise ValueError("poll_interval must be more than 0")
        if self.pipes_root is not None and not self.pipes_root.startswith(("dbfs:/", "/Volumes/")):
            raise ValueError(f"pipes_root must start with dbfs:/ or /Volumes/, not {self.pipes_root!r}")
        return dg.Definitions(assets=[self._build_asset(task) for task in self.tasks])

    def workspace_client(self) -> "WorkspaceClient":
        """Built by the run that uses it, so nothing is contacted when the location loads."""
        from databricks.sdk import WorkspaceClient

        return WorkspaceClient(**{k: _late(f"workspace.{k}", v) for k, v in self.workspace.items()})

    def task_body(self, task: DatabricksTask) -> Dict[str, Any]:
        """The task as the Jobs API takes it, without what Pipes adds."""
        where = task.asset.key.to_user_string()
        body: Dict[str, Any] = copy.deepcopy(task.task)
        if task.notebook_path:
            body["notebook_task"] = {**body.get("notebook_task", {}), "notebook_path": task.notebook_path}
        kind = _kind(where, body)
        if task.parameters:
            if kind != "notebook_task":
                raise ValueError(f"{where}: parameters are for a notebook; put a {kind}'s in task")
            given = {**(body[kind].get("base_parameters") or {}), **task.parameters}
            body[kind]["base_parameters"] = {k: _widget(v) for k, v in given.items()}

        cluster_id = task.cluster_id or (self.cluster_id if kind in _CLUSTER_TASKS else None)
        if cluster_id and not (_CLUSTER_KEYS | {"environment_key"}) & set(body):
            body["existing_cluster_id"] = cluster_id
        on_cluster = bool(_CLUSTER_KEYS & set(body))

        pipes = self._uses_pipes(kind)
        if task.extras and not pipes:
            raise ValueError(f"{where}: extras travel through Pipes, which this {kind} runs without")
        if pipes and not on_cluster and (self.pipes_root or "").startswith("dbfs:"):
            raise ValueError(
                f"{where}: without a cluster the task is serverless, which cannot reach DBFS. Name a "
                "cluster, set pipes_root to a /Volumes/ path, or to null to run without Pipes."
            )
        if pipes and kind != "notebook_task" and body[kind].get("named_parameters"):
            raise ValueError(f"{where}: Pipes passes positional parameters, so named_parameters cannot be set")

        if on_cluster and "libraries" not in body:
            libraries = task.libraries if task.libraries is not None else self.libraries
            if libraries is None:
                libraries = [PIPES_LIBRARY] if pipes else []
            if libraries:
                body["libraries"] = copy.deepcopy(libraries)
        body.setdefault("task_key", re.sub(r"[^A-Za-z0-9_-]", "_", task.asset.key.path[-1])[:100])
        return body

    def _uses_pipes(self, kind: str) -> bool:
        return self.pipes_root is not None and kind in PIPES_TASKS

    def _build_asset(self, task: DatabricksTask) -> dg.AssetsDefinition:
        where = task.asset.key.to_user_string()
        body = self.task_body(task)
        kind = _kind(where, body)
        submit = {"run_name": where, **self.submit, **task.submit}
        clash = {"tasks", "idempotency_token"} & set(submit)
        if clash:
            raise ValueError(f"{where}: submit cannot set {sorted(clash)}")
        kinds = {"databricks", *task.asset.kinds}
        if len(kinds) > _MAX_KINDS:
            raise ValueError(f"{where}: at most {_MAX_KINDS} kinds, counting databricks; got {sorted(kinds)}")
        op = task.op

        @dg.multi_asset(
            specs=[task.asset.replace_attributes(kinds=kinds)],
            name=(op and op.name) or task.asset.key.to_python_identifier(),
            op_tags=op and op.tags,
            description=getattr(op, "description", None),
            pool=getattr(op, "pool", None),
            backfill_policy=getattr(op, "backfill_policy", None),
        )
        def _run(context: dg.AssetExecutionContext) -> Any:
            client = self.workspace_client()
            if self._uses_pipes(kind):
                yield from run_task_with_pipes(
                    context,
                    client,
                    body,
                    submit,
                    poll_interval=self.poll_interval,
                    root=self.pipes_root or "",
                    include_stdio=self.include_stdio,
                    extras=task.extras,
                )
            else:
                metadata = run_task(context, client, body, submit, poll_interval=self.poll_interval)
                yield dg.MaterializeResult(metadata=metadata)

        return _run


def build_databricks_defs(attributes: Mapping[str, Any]) -> dg.Definitions:
    """The definitions for the component's YAML ``attributes``, callable from Python.

    An ``EnvVar`` in ``workspace`` is read when a run starts; anywhere else, now.
    """
    attrs = {
        key: _env_refs(value) if key == "workspace" else _early(key, value)
        for key, value in attributes.items()
        if value is not None or key == "pipes_root"  # null means something there
    }
    return DatabricksTaskComponent.resolve_from_dict(attrs).build_defs(None)


def _kind(where: str, body: Mapping[str, Any]) -> str:
    kinds = [key for key in body if key.endswith("_task")]
    if len(kinds) != 1:
        raise ValueError(f"{where}: needs notebook_path, or one `..._task` in task; got {kinds or 'neither'}")
    return kinds[0]


def _widget(value: Any) -> str:
    """Widget values are strings; a YAML boolean reads the way YAML writes it."""
    return str(value).lower() if isinstance(value, bool) else str(value)


def _env_refs(value: Any) -> Any:
    """``EnvVar`` as ``{env: NAME}``: it is a ``str`` of the name, and would pass for a value."""
    if isinstance(value, dg.EnvVar):
        ref = {"env": value.env_var_name}
        if isinstance(value, ExpandedEnvVar):
            ref.update(prefix=value.prefix, postfix=value.postfix)
        return ref
    if isinstance(value, Mapping):
        return {k: _env_refs(v) for k, v in value.items()}
    return value


def _early(where: str, value: Any) -> Any:
    if isinstance(value, dg.EnvVar):
        return _late(where, _env_refs(value))
    if isinstance(value, Mapping):
        return {k: _early(f"{where}.{k}", v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_early(f"{where}[{i}]", v) for i, v in enumerate(value)]
    return value


def _late(where: str, value: Any) -> Any:
    """An unset variable is an error: without it the SDK would try some other login."""
    if isinstance(value, Mapping) and "env" in value and set(value) <= _ENV_REF_KEYS:
        raw = os.getenv(str(value["env"]))
        if raw is None:
            raise ValueError(f"{where}: environment variable {value['env']} is not set")
        return f"{value.get('prefix', '')}{raw}{value.get('postfix', '')}"
    return value


__all__ = ["DatabricksTask", "DatabricksTaskComponent", "build_databricks_defs"]
