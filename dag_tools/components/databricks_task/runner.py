"""Submitting one Databricks task as a one-time run, and waiting for it."""
from __future__ import annotations

import time
import uuid
from typing import TYPE_CHECKING, Any, Dict, Mapping, Sequence

import dagster as dg

from dag_tools.components.databricks_task.pipes import (
    DatabricksContextInjector,
    DatabricksMessageReader,
    with_pipes_params,
)

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.jobs import Run

_FINISHED = frozenset({"TERMINATED", "SKIPPED", "INTERNAL_ERROR"})


class _AsIs(Dict[str, Any]):
    """A request body in the REST API's own words, where the SDK wants one of its objects."""

    def as_dict(self) -> Dict[str, Any]:
        return dict(self)


def _as_is(value: Any) -> Any:
    if isinstance(value, Mapping):
        return _AsIs(value)
    if isinstance(value, list):
        return [_as_is(item) for item in value]
    return value


def _value(enum: Any) -> str:
    return str(getattr(enum, "value", enum) or "")


def run_task(
    context: dg.AssetExecutionContext,
    client: "WorkspaceClient",
    task: Mapping[str, Any],
    submit: Mapping[str, Any],
    *,
    poll_interval: float,
) -> Dict[str, dg.MetadataValue]:
    """Run one task to its end and return the run's metadata; a run that failed raises.

    However the wait ends early, the Databricks run is cancelled.
    """
    run_id = client.jobs.submit(
        tasks=[_AsIs(task)],
        idempotency_token=uuid.uuid4().hex,  # a repeated request must not start a second run
        **{key: _as_is(value) for key, value in submit.items()},
    ).bind()["run_id"]
    context.log.info("Databricks run %s submitted", run_id)
    try:
        run = _wait(context, client, run_id, poll_interval)
    except BaseException:
        context.log.warning("Cancelling Databricks run %s", run_id)
        try:
            client.jobs.cancel_run(run_id)
        except Exception as error:
            context.log.error("Could not cancel Databricks run %s: %s", run_id, error)
        raise
    metadata: Dict[str, dg.MetadataValue] = {"databricks/run_id": dg.MetadataValue.text(str(run_id))}
    if run.run_page_url:
        metadata["databricks/run_url"] = dg.MetadataValue.url(run.run_page_url)
    result = _value(run.state.result_state)
    if result != "SUCCESS":
        raise dg.Failure(
            f"Databricks run {run_id} ended {result or _value(run.state.life_cycle_state)}: "
            f"{_error(client, run) or run.state.state_message or 'no message'}",
            metadata=metadata,
        )
    return metadata


def _wait(
    context: dg.AssetExecutionContext, client: "WorkspaceClient", run_id: int, poll_interval: float
) -> "Run":
    seen = None
    while True:
        run = client.jobs.get_run(run_id)
        state = _value(run.state.life_cycle_state)
        if state != seen:
            context.log.info("Databricks run %s is %s %s", run_id, state, run.run_page_url or "")
            seen = state
        if state in _FINISHED:
            return run
        time.sleep(poll_interval)


def _error(client: "WorkspaceClient", run: "Run") -> str:
    """The task's own error, where Databricks still has it."""
    try:
        return client.jobs.get_run_output(run.tasks[0].run_id).error or ""
    except Exception:
        return ""


def run_task_with_pipes(
    context: dg.AssetExecutionContext,
    client: "WorkspaceClient",
    task: Mapping[str, Any],
    submit: Mapping[str, Any],
    *,
    poll_interval: float,
    root: str,
    include_stdio: bool,
    extras: Mapping[str, Any],
) -> Sequence[Any]:
    """Run one task in a Pipes session; what it reports becomes the asset's results."""
    with dg.open_pipes_session(
        context=context,
        context_injector=DatabricksContextInjector(client, root),
        message_reader=DatabricksMessageReader(
            client, root, interval=poll_interval, include_stdio=include_stdio
        ),
        extras=dict(extras),
    ) as session:
        metadata = run_task(
            context, client, with_pipes_params(task, session), submit, poll_interval=poll_interval
        )
    return session.get_results(metadata=metadata)
