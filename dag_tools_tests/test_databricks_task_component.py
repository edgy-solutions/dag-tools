"""`DatabricksTaskComponent`, through the real Databricks SDK against a local REST API.

The API's "notebook" reports through the real `dagster_pipes`.
"""
from __future__ import annotations

import base64
import json
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Iterator, List, Optional, Set
from urllib.parse import parse_qsl, unquote, urlparse

import dagster as dg
import dagster_pipes as pipes
import pytest

pytest.importorskip("databricks.sdk")

from dagster.components.resolved.core_models import OpSpec  # noqa: E402

import dag_tools  # noqa: E402
from dag_tools.components.databricks_task import DatabricksTaskComponent, build_databricks_defs  # noqa: E402
from dag_tools.components.databricks_task import runner as runner_module  # noqa: E402
from dag_tools.components.databricks_task.pipes import DatabricksMessageReader  # noqa: E402
from dag_tools.utils.env import ExpandedEnvVar, update_from_env  # noqa: E402

KEY = dg.AssetKey(["plant", "0101-cluster", "scores"])
NOTEBOOK = "/Workspace/Shared/scores"


class Databricks:
    """What the fake workspace holds, and what it was asked."""

    def __init__(self) -> None:
        self.files: Dict[str, bytes] = {}
        self.dirs: Set[str] = set()
        self.made: List[str] = []
        self.submitted: List[Dict[str, Any]] = []
        self.tokens: List[Optional[str]] = []
        self.cancelled: List[int] = []
        self.handles: Dict[int, str] = {}
        self.states = [("TERMINATED", "SUCCESS")]
        self.code: Callable[["Databricks", Dict[str, Any]], None] = lambda api, task: None
        self.fail_delete = False
        self.url = ""

    # One method per endpoint; None is a 404.

    def submit(self, body):
        self.submitted.append(body)
        self.code(self, body["tasks"][0])
        return {"run_id": 77}

    def get_run(self, query):
        life, result = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        state = {"life_cycle_state": life, "state_message": "the message"}
        if result:
            state["result_state"] = result
        return {"run_id": 77, "run_page_url": "https://example.test/run/77", "state": state,
                "tasks": [{"run_id": 78, "task_key": "t"}]}

    def put_file(self, path, data):
        self.files[path] = data

    def under(self, path):
        return [f for f in self.files if f.startswith(path + "/")]

    def remove(self, path):
        for name in [*self.under(path), path]:
            self.files.pop(name, None)
        self.dirs.discard(path)

    def dbfs(self, verb, args):
        path = args.get("path")
        if verb == "mkdirs":
            self.dirs.add(path)
            self.made.append(path)
        elif verb == "create":
            self.handles[1] = path
            self.files[path] = b""
            return {"handle": 1}
        elif verb == "add-block":
            self.files[self.handles[int(args["handle"])]] += base64.b64decode(args["data"])
        elif verb == "get-status":
            if path in self.files:
                return {"path": path, "is_dir": False, "file_size": len(self.files[path])}
            return {"path": path, "is_dir": True} if path in self.dirs else None
        elif verb == "read":
            start = int(args.get("offset", 0))
            data = self.files[path][start:start + int(args.get("length", 1 << 20))]
            return {"bytes_read": len(data), "data": base64.b64encode(data).decode()}
        elif verb == "delete":
            if self.fail_delete:
                return None
            self.remove(path)
        return {}


class Handler(BaseHTTPRequestHandler):
    api: Databricks

    def log_message(self, *args: Any) -> None:
        pass

    def reply(self, answer: Any, status: int = 200) -> None:
        body = answer
        if answer is None:
            status, body = 404, {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "not found"}
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header(
            "Content-Type", "application/octet-stream" if isinstance(body, bytes) else "application/json"
        )
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(raw)

    def handle_any(self) -> None:
        try:
            self.answer()
        except Exception as error:  # a dropped connection would be retried for minutes
            message = f"{type(error).__name__}: {error}"
            self.reply({"error_code": "INVALID_PARAMETER_VALUE", "message": message}, 400)

    def answer(self) -> None:
        url = urlparse(self.path)
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        path, api = unquote(url.path), self.api
        query = dict(parse_qsl(url.query))
        for prefix, files in (("/api/2.0/fs/files", True), ("/api/2.0/fs/directories", False)):
            if path.startswith(prefix):
                return self.reply(self.volume(path[len(prefix):].rstrip("/"), raw, files))
        args = {**query, **(json.loads(raw) if raw else {})}
        last = path.rpartition("/")[2]
        if "/dbfs/" in path:
            return self.reply(api.dbfs(last, args))
        if path.endswith("/jobs/runs/submit"):
            api.tokens.append(self.headers.get("Authorization"))
            return self.reply(api.submit(args))
        if path.endswith("/jobs/runs/get"):
            return self.reply(api.get_run(args))
        if path.endswith("/jobs/runs/get-output"):
            return self.reply({"error": "ValueError: no rows"})
        if path.endswith("/jobs/runs/cancel"):
            api.cancelled.append(int(args["run_id"]))
            return self.reply({})
        return self.reply(None)

    def volume(self, path: str, raw: bytes, files: bool) -> Any:
        api = self.api
        if self.command == "PUT":
            if files:
                api.files[path] = raw
            else:
                api.dirs.add(path)
                api.made.append(path)
            return {}
        if self.command == "DELETE":
            api.remove(path)
            return {}
        if files:
            return api.files.get(path)
        if path not in api.dirs:
            return None
        return {"contents": [{"path": f, "is_directory": False} for f in api.under(path)]}

    do_GET = do_POST = do_PUT = do_DELETE = do_HEAD = handle_any


@pytest.fixture
def databricks(monkeypatch: pytest.MonkeyPatch) -> Iterator[Databricks]:
    api = Databricks()
    server = ThreadingHTTPServer(("127.0.0.1", 0), type("Bound", (Handler,), {"api": api}))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    api.url = f"http://127.0.0.1:{server.server_port}"
    for name in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_CONFIG_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("PLANT_HOST", api.url)
    monkeypatch.setenv("PLANT_TOKEN", "t0ken")
    # How long a run that reported nothing is listened to.
    monkeypatch.setattr("dagster._core.pipes.utils.WAIT_FOR_LOGS_AFTER_EXECUTION_INTERVAL", 0)
    yield api
    server.shutdown()
    server.server_close()


def attributes(task: Optional[Dict[str, Any]] = None, **extra: Any) -> Dict[str, Any]:
    return {
        "workspace": {"host": {"env": "PLANT_HOST"}, "token": {"env": "PLANT_TOKEN"}},
        "cluster_id": "0101-cluster",
        "poll_interval": 0.01,
        "tasks": [{"asset": {"key": KEY.to_user_string()}, "notebook_path": NOTEBOOK, **(task or {})}],
        **extra,
    }


def only_asset(attrs: Dict[str, Any]) -> dg.AssetsDefinition:
    (asset,) = build_databricks_defs(attrs).assets or []
    assert isinstance(asset, dg.AssetsDefinition)
    return asset


def run(attrs: Dict[str, Any], **kwargs: Any) -> dg.ExecuteInProcessResult:
    return dg.materialize([only_asset(attrs)], **kwargs)


def metadata(result: dg.ExecuteInProcessResult) -> Dict[str, Any]:
    (event,) = result.asset_materializations_for_node(KEY.to_python_identifier())
    return {k: v.value for k, v in event.metadata.items()}


class _Context(pipes.PipesContextLoader):
    def __init__(self, api: Databricks) -> None:
        self.api = api

    @contextmanager
    def load_context(self, params):
        yield json.loads(self.api.files[params["path"]])


class _Writer(pipes.PipesBlobStoreMessageWriter):
    def __init__(self, api: Databricks) -> None:
        super().__init__(interval=0.05)
        self.api = api

    def make_channel(self, params):
        api, path, interval = self.api, params["path"], self.interval

        class Channel(pipes.PipesBlobStoreMessageWriterChannel):
            def upload_messages_chunk(self, payload, index):
                text = payload.read()
                api.put_file(f"{path}/{index}.json", text if isinstance(text, bytes) else text.encode())

        return Channel(interval=interval)


def reports(params: Callable[[Dict[str, Any]], Any], seen: Optional[Dict[str, Any]] = None) -> Callable:
    """A notebook that reports its row count, reading what starts Pipes with ``params``."""

    def code(api: Databricks, task: Dict[str, Any]) -> None:
        with pipes.PipesContext(params(task), _Context(api), _Writer(api)) as context:
            if seen is not None:
                seen.update(extras=dict(context.extras), key=context.asset_key)
            context.report_asset_materialization(metadata={"rows": 3})

    return code


def widgets(task: Dict[str, Any]) -> Any:
    class Dbutils:
        """`dbutils.widgets`"""

        def get(self, name: str) -> str:
            return task["notebook_task"]["base_parameters"][name]

    given = task["notebook_task"]["base_parameters"]
    mapping = {k: given[k] for k in ("DAGSTER_PIPES_CONTEXT", "DAGSTER_PIPES_MESSAGES")}
    assert all(Dbutils().get(k) for k in mapping)
    return pipes.PipesMappingParamsLoader(mapping)


# -- what is submitted -----------------------------------------------------


def test_a_notebook_runs_on_its_cluster_and_reports_through_pipes(databricks):
    seen: Dict[str, Any] = {}
    databricks.code = reports(widgets, seen)
    databricks.states = [("PENDING", None), ("RUNNING", None), ("TERMINATED", "SUCCESS")]
    result = run(attributes({"extras": {"since": "2026"}, "parameters": {"full": True, "n": 2}}))

    (body,) = databricks.submitted
    assert body["run_name"] == "plant/0101-cluster/scores"
    assert body["idempotency_token"]
    (task,) = body["tasks"]
    given = task["notebook_task"].pop("base_parameters")
    assert given.pop("DAGSTER_PIPES_CONTEXT") and given.pop("DAGSTER_PIPES_MESSAGES")
    assert given == {"full": "true", "n": "2"}
    assert task == {
        "task_key": "scores",
        "existing_cluster_id": "0101-cluster",
        "libraries": [{"pypi": {"package": "dagster-pipes"}}],
        "notebook_task": {"notebook_path": NOTEBOOK},
    }
    assert databricks.tokens == ["Bearer t0ken"]
    assert seen == {"extras": {"since": "2026"}, "key": "plant/0101-cluster/scores"}
    assert metadata(result) == {
        "rows": 3,
        "databricks/run_id": "77",
        "databricks/run_url": "https://example.test/run/77",
    }
    assert not databricks.cancelled


@pytest.mark.parametrize("root, made", [("dbfs:/tmp", "/tmp/"), ("/Volumes/a/b/c", "/Volumes/a/b/c/")])
def test_the_pipes_files_go_where_the_root_says_and_are_removed(databricks, root, made):
    databricks.code = reports(widgets)
    assert metadata(run(attributes(pipes_root=root)))["rows"] == 3
    assert len(databricks.made) == 2 and all(p.startswith(made) for p in databricks.made)
    assert not databricks.files and not databricks.dirs


def test_a_script_gets_pipes_through_its_arguments(databricks):
    def params(task):
        arguments = task["spark_python_task"]["parameters"]
        assert arguments[:2] == ["--day", "1"]
        pairs = dict(zip(arguments[2::2], arguments[3::2]))
        return pipes.PipesMappingParamsLoader({
            "DAGSTER_PIPES_CONTEXT": pairs["--dagster-pipes-context"],
            "DAGSTER_PIPES_MESSAGES": pairs["--dagster-pipes-messages"],
        })

    databricks.code = reports(params)
    script = {"python_file": "dbfs:/jobs/a.py", "parameters": ["--day", "1"]}
    result = run(attributes({"notebook_path": None, "task": {"spark_python_task": script}}))
    assert metadata(result)["rows"] == 3


def test_a_notebook_that_reports_nothing_still_materializes(databricks):
    assert set(metadata(run(attributes()))) == {"databricks/run_id", "databricks/run_url"}


def test_without_pipes_nothing_is_written_to_the_workspace(databricks):
    result = run(attributes(pipes_root=None))
    assert metadata(result)["databricks/run_id"] == "77"
    (task,) = databricks.submitted[0]["tasks"]
    assert not databricks.made
    assert "libraries" not in task and "base_parameters" not in task["notebook_task"]


def test_a_task_that_takes_no_parameters_runs_without_pipes_or_cluster(databricks):
    sql = {"sql_task": {"warehouse_id": "w", "file": {"path": "/q.sql"}}}
    run(attributes({"notebook_path": None, "task": sql}))
    (task,) = databricks.submitted[0]["tasks"]
    assert task == {"task_key": "scores", **sql}
    assert not databricks.made


def test_the_request_is_the_rest_apis_own(databricks):
    environments = [{"environment_key": "e", "spec": {"client": "3", "dependencies": ["dagster-pipes"]}}]
    run(attributes(
        {"task": {"environment_key": "e", "timeout_seconds": 60, "not_in_the_sdk_yet": 1},
         "submit": {"environments": environments}},
        submit={"run_name": "nightly", "timeout_seconds": 90},
        pipes_root="/Volumes/a/b/c",
    ))
    (body,) = databricks.submitted
    assert (body["run_name"], body["timeout_seconds"], body["environments"]) == ("nightly", 90, environments)
    (task,) = body["tasks"]
    assert (task["environment_key"], task["timeout_seconds"], task["not_in_the_sdk_yet"]) == ("e", 60, 1)
    assert "existing_cluster_id" not in task and "libraries" not in task


def test_strings_reach_the_api_as_strings(databricks, monkeypatch):
    monkeypatch.setenv("WORKERS", "4")
    run(attributes({
        "parameters": {"version": "1.10", "day": "01", "flag": "True"},
        "task": {"new_cluster": {"spark_version": "15.4", "num_workers": "{{ env('WORKERS') }}"}},
        "libraries": [{"pypi": {"package": "7"}}],
    }, pipes_root=None))
    (task,) = databricks.submitted[0]["tasks"]
    assert task["notebook_task"]["base_parameters"] == {"version": "1.10", "day": "01", "flag": "True"}
    assert task["new_cluster"] == {"spark_version": "15.4", "num_workers": 4}
    assert task["libraries"] == [{"pypi": {"package": "7"}}]


def test_a_new_cluster_replaces_the_components(databricks):
    run(attributes({"task": {"new_cluster": {"num_workers": 1}}, "libraries": [{"pypi": {"package": "x"}}]}))
    (task,) = databricks.submitted[0]["tasks"]
    assert task["new_cluster"] == {"num_workers": 1} and "existing_cluster_id" not in task
    assert task["libraries"] == [{"pypi": {"package": "x"}}]


def test_a_second_run_is_not_the_first_one_again(databricks):
    asset = only_asset(attributes())
    dg.materialize([asset])
    dg.materialize([asset])
    first, second = databricks.submitted
    assert first["idempotency_token"] != second["idempotency_token"]
    path = "DAGSTER_PIPES_CONTEXT"
    assert (first["tasks"][0]["notebook_task"]["base_parameters"][path]
            != second["tasks"][0]["notebook_task"]["base_parameters"][path])


# -- how a run ends --------------------------------------------------------


@pytest.mark.parametrize("state, said", [
    (("TERMINATED", "FAILED"), "FAILED"),
    (("TERMINATED", "CANCELED"), "CANCELED"),
    (("INTERNAL_ERROR", None), "INTERNAL_ERROR"),
    (("SKIPPED", None), "SKIPPED"),
])
def test_a_run_that_did_not_succeed_fails_the_asset(databricks, state, said):
    databricks.states = [state]
    result = run(attributes(pipes_root=None), raise_on_error=False)
    (failure,) = result.get_step_failure_events()
    details = failure.step_failure_data.user_failure_data
    assert f"ended {said}: ValueError: no rows" in details.description
    assert details.metadata["databricks/run_url"].value == "https://example.test/run/77"
    assert not result.get_asset_materialization_events()
    assert not databricks.cancelled


@pytest.mark.parametrize("root", ["dbfs:/tmp", None])
def test_an_interrupted_run_is_cancelled_and_not_materialized(databricks, monkeypatch, root):
    databricks.states = [("RUNNING", None)]

    def interrupt(seconds):
        raise dg.DagsterExecutionInterruptedError()

    monkeypatch.setattr(runner_module, "time", type("T", (), {"sleep": staticmethod(interrupt)}))
    with pytest.raises(dg.DagsterExecutionInterruptedError):
        run(attributes(pipes_root=root))
    assert databricks.cancelled == [77]
    assert not databricks.files and not databricks.dirs


def test_leftover_files_do_not_fail_a_run(databricks):
    databricks.fail_delete = True
    assert run(attributes()).success


def test_a_half_written_message_file_is_read_later(databricks):
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient(host=databricks.url, token="t")
    reader = DatabricksMessageReader(client, "dbfs:/tmp", interval=1, include_stdio=False)
    for text in (None, b"", b'{"a": 1}\n{"b"'):
        if text is not None:
            databricks.files["/tmp/m/1.json"] = text
        assert reader.download_messages(None, {"path": "/tmp/m"}) is None
    databricks.files["/tmp/m/1.json"] = b'{"a": 1}\n{"b": 2}\n'
    assert reader.download_messages(None, {"path": "/tmp/m"}) == (2, '{"a": 1}\n{"b": 2}\n')


# -- definitions -----------------------------------------------------------


def test_the_asset_is_what_the_yaml_says():
    pool = {"pool": "dbx"} if "pool" in OpSpec.__annotations__ else {}  # not in every Dagster we support
    asset = only_asset(attributes({
        "asset": {"key": KEY.to_user_string(), "kinds": ["mlflow"], "group_name": "ml",
                  "deps": ["dlt/plant/stage/history"]},
        "op": {"tags": {"team": "ml"}, **pool},
    }))
    (spec,) = asset.specs
    assert spec.key == KEY
    assert spec.kinds == {"databricks", "mlflow"}
    assert spec.group_name == "ml"
    assert [d.asset_key.to_user_string() for d in spec.deps] == ["dlt/plant/stage/history"]
    assert asset.op.name == "plant__0101_cluster__scores"
    assert asset.op.tags["team"] == "ml"
    assert asset.op.pool == pool.get("pool")


def test_the_component_loads_from_yaml_and_contacts_nothing(monkeypatch):
    monkeypatch.setenv("SCORES_NOTEBOOK", NOTEBOOK)
    assert dag_tools.DatabricksTaskComponent is DatabricksTaskComponent
    component = DatabricksTaskComponent.resolve_from_yaml(f"""
workspace:
  host: {{env: NOT_SET_ANYWHERE}}
cluster_id: 0101-cluster
tasks:
  - asset: {{key: {KEY.to_user_string()}}}
    notebook_path: "{{{{ env('SCORES_NOTEBOOK') }}}}"
""")
    assert component.task_body(component.tasks[0])["notebook_task"] == {"notebook_path": NOTEBOOK}
    assert len(list(component.build_defs(None).assets or [])) == 1


def test_an_unset_login_variable_names_itself(databricks, monkeypatch):
    monkeypatch.delenv("PLANT_TOKEN")
    with pytest.raises(ValueError, match="workspace.token: environment variable PLANT_TOKEN is not set"):
        run(attributes())
    assert not databricks.submitted


def test_a_config_file_block_may_hold_env_vars(databricks, monkeypatch):
    monkeypatch.setenv("PLANT_CLUSTER", "0202-other")
    block = update_from_env({"b": attributes(cluster_id={"env": "PLANT_CLUSTER"})})["b"]
    assert isinstance(block["workspace"]["host"], dg.EnvVar)
    run(block)
    assert databricks.submitted[0]["tasks"][0]["existing_cluster_id"] == "0202-other"


def test_prefixed_env_vars_keep_their_prefix(databricks, monkeypatch):
    monkeypatch.setenv("PLANT_PORT", databricks.url.rpartition(":")[2])
    host = ExpandedEnvVar("PLANT_PORT", prefix="http://127.0.0.1:")
    run(attributes(workspace={"host": host, "token": dg.EnvVar("PLANT_TOKEN")}, pipes_root=None))
    assert databricks.tokens == ["Bearer t0ken"]


@pytest.mark.parametrize("task, extra, said", [
    ({"notebook_path": None}, {}, "needs notebook_path"),
    ({"task": {"sql_task": {}}}, {}, "needs notebook_path, or one"),
    ({"notebook_path": None, "task": {"sql_task": {}}, "parameters": {"a": 1}}, {}, "parameters are for a notebook"),
    ({"extras": {"a": 1}}, {"pipes_root": None}, "extras travel through Pipes"),
    ({}, {"cluster_id": None}, "serverless"),
    ({}, {"pipes_root": "s3://bucket/x"}, "pipes_root must start with"),
    ({}, {"poll_interval": 0}, "poll_interval"),
    ({"submit": {"tasks": []}}, {}, "submit cannot set"),
    ({"asset": {"key": "a", "kinds": ["x", "y", "z"]}}, {}, "at most 3 kinds"),
    ({"notebook_path": None, "task": {"python_wheel_task": {"named_parameters": {"a": "1"}}}}, {}, "named_parameters"),
])
def test_a_task_that_could_not_run_is_refused_when_the_location_loads(task, extra, said):
    with pytest.raises(ValueError, match=said):
        build_databricks_defs(attributes(task, **extra))


def test_unknown_fields_are_refused():
    with pytest.raises(Exception, match="notebok_path"):
        build_databricks_defs(attributes({"notebok_path": "x"}))
