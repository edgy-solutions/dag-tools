"""Characterization: what dag-tools publishes to DataHub today, and which recipe settings match it.

Skips unless DAGTOOLS_E2E_DATAHUB_CHAR=1. Needs, on loopback: a throwaway DataHub
(as .github/workflows/datahub-characterization.yml starts it) and the job's platforms
from dag_tools_tests/datahub_characterization/compose.yaml.

It judges nothing. It records what DataHub holds after each step and compares that
with the committed recording; a difference means "changed", not "wrong". The
observed record is written to $DAGTOOLS_CHAR_OUT either way, so a new recording is
taken from the CI artifact.

The steps, for the job named by DAGTOOLS_CHAR_JOB:
1. dag-tools publishes through its real path: a defs folder with the dlt, dbt and
   DataHub lineage components, loaded as a deployment loads it; every asset
   materializes on an ephemeral instance; the lineage sensor ticks before (to set
   its cursor) and after. The dbt component runs its own `datahub ingest`; in the
   `dbt` job it does not (no `datahub_config`, no dlt, no Postgres), so what the
   sensor alone publishes for dbt assets is the baseline.
2. DataHub's own recipe for each platform runs once per row in
   datahub_characterization/rows.py; each row is rolled back before the next. The
   `dbt` job's recipe reads the manifest and catalog of its project, which exist only
   after `dbt docs generate` has run (RUNTIME_BASE).
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple

import pytest

# One endpoint for the seed, the dlt source and the s3 recipe: a host NAME (see rows.py).
from dag_tools_tests.datahub_characterization.rows import S3_ENDPOINT

pytestmark = pytest.mark.skipif(
    os.environ.get("DAGTOOLS_E2E_DATAHUB_CHAR") != "1",
    reason="set DAGTOOLS_E2E_DATAHUB_CHAR=1 with a throwaway DataHub and the job's platforms on loopback",
)

HERE = Path(__file__).parent / "datahub_characterization"
GMS = os.environ.get("DAGTOOLS_CHAR_GMS", "http://127.0.0.1:8080")
JOB = os.environ.get("DAGTOOLS_CHAR_JOB", "postgres")
SERVER_KEY = os.environ.get("DAGTOOLS_CHAR_SERVER_KEY", "local")
SERVER_TAG = os.environ.get("DAGTOOLS_CHAR_SERVER_TAG", "unknown")
OUT = os.environ.get("DAGTOOLS_CHAR_OUT")
SUPERSET = "http://127.0.0.1:58088"


def _client_version(python: str) -> str:
    out = subprocess.run(
        [python, "-c", "import importlib.metadata as m; print(m.version('acryl-datahub'))"],
        capture_output=True, text=True, check=True,
    )
    return out.stdout.strip()


def _recipe_cli() -> Path:
    cli = os.environ.get("DAGTOOLS_CHAR_RECIPE_CLI")
    if not cli or not Path(cli).is_file():
        pytest.fail("DAGTOOLS_CHAR_RECIPE_CLI must name the `datahub` CLI of the recipe venv",
                    pytrace=False)
    return Path(cli)



# A recipe config ignores keys it does not know, so a misspelt key would make a row record
# nothing. Each listed config is checked in the recipe venv, the only place its plugin is
# installed: (key holding the settings, "" for the top level; module; class).
RECIPE_CONFIGS: Dict[str, List[Tuple[str, str, str]]] = {
    "s3": [
        ("", "datahub.ingestion.source.s3.config", "DataLakeSourceConfig"),
        ("aws_config", "datahub.ingestion.source.aws.aws_common", "AwsConnectionConfig"),
    ],
}

_FIELDS_SCRIPT = (
    "import importlib, json, sys\n"
    "cls = getattr(importlib.import_module(sys.argv[1]), sys.argv[2])\n"
    "print(json.dumps(sorted(cls.model_fields)))\n"
)


def _check_recipe_keys() -> None:
    """Fails before anything runs if a row of this job names a key its config lacks."""
    from dag_tools_tests.datahub_characterization.rows import JOBS

    python = str(_recipe_cli().parent / "python")
    for source_type, base, rows in JOBS[JOB]:
        for key, module, name in RECIPE_CONFIGS.get(source_type, []):
            out = subprocess.run([python, "-c", _FIELDS_SCRIPT, module, name],
                                 capture_output=True, text=True)
            if out.returncode != 0:
                pytest.fail(f"could not read the fields of {name} in the recipe venv:\n"
                            + out.stderr[-2000:], pytrace=False)
            fields = set(json.loads(out.stdout))
            settings = [base, *(row for _, row in rows)]
            keys = {k for d in settings for k in ((d.get(key) or {}) if key else d)}
            unknown = sorted(keys - fields)
            if unknown:
                pytest.fail(f"{source_type} rows use keys {name} does not have: {unknown}",
                            pytrace=False)

# --- dag-tools' side -------------------------------------------------------------

def _component_yaml(path: Path, type_name: str, attributes: Dict[str, Any]) -> None:
    path.mkdir(parents=True, exist_ok=True)
    # JSON is valid YAML.
    (path / "component.yaml").write_text(json.dumps({"type": type_name, "attributes": attributes}))


def _new_defs(root: Path) -> Path:
    """An empty project package with a defs folder, found through dg.toml (the dbt
    component keeps its state under the project)."""
    pkg = "char_" + uuid.uuid4().hex[:8]
    defs = root / pkg / "defs"
    defs.mkdir(parents=True)
    (root / pkg / "__init__.py").write_text("")
    (defs / "__init__.py").write_text("")
    (root / "dg.toml").write_text(f'directory_type = "project"\n\n[project]\nroot_module = "{pkg}"\n')
    return defs


CLICKHOUSE_DEST: Dict[str, Any] = {
    "type": "clickhouse", "drivername": "clickhouse",
    "host": "127.0.0.1", "port": 59000, "http_port": 58123, "secure": 0,
    "username": "char", "password": "char", "database": "char_wh",
    "destination": {},
}


def _lineage_component(defs: Path) -> None:
    """The lineage component, as a deployment writes it."""
    _component_yaml(defs / "c_lineage", "dag_tools.components.datahub_lineage.DatahubLineageComponent", {
        "datahub_config": {"server": GMS},
        "default_status": "RUNNING",
    })


def _dbt_and_lineage(root: Path, defs: Path, fixture: str, own_ingest: bool = True) -> Path:
    """The dbt project on ClickHouse (it publishes through its own `datahub ingest`,
    unless `own_ingest` is False: plain `dbt build`), then the lineage component, as a
    deployment writes them. Returns the copied project."""
    dbt_dir = root / fixture
    shutil.copytree(HERE / "fixtures" / fixture, dbt_dir)
    dbt_attributes: Dict[str, Any] = {"project": str(dbt_dir)}
    if own_ingest:
        dbt_attributes["datahub_config"] = {"server": GMS}
    _component_yaml(defs / "b_dbt", "dag_tools.components.dbt_project.CustomDbtProjectComponent",
                    dbt_attributes)
    _lineage_component(defs)
    env = dict(os.environ, DBT_PROFILES_DIR=str(dbt_dir))
    parsed = subprocess.run(
        ["dbt", "parse", "--project-dir", str(dbt_dir), "--profiles-dir", str(dbt_dir)],
        env=env, capture_output=True, text=True,
    )
    if parsed.returncode != 0:
        pytest.fail("dbt parse failed:\n" + (parsed.stdout + parsed.stderr)[-4000:], pytrace=False)
    os.environ["DBT_PROFILES_DIR"] = str(dbt_dir)
    return dbt_dir


def _postgres_project(root: Path) -> Path:
    """dlt Postgres -> ClickHouse, dbt on ClickHouse, lineage."""
    defs = _new_defs(root)
    _component_yaml(defs / "a_dlt", "dag_tools.components.dlt_pipeline.DltPipelineComponent", {
        "source_config": {
            "type": "sql_database", "drivername": "postgresql",
            "host": "127.0.0.1", "port": 55434, "username": "char", "password": "char",
            "database": "char_src", "schema": "harbor",
        },
        "dest_config": CLICKHOUSE_DEST,
        "pipelines": {"harbor_landing": {"sources": ["crates", "DockShifts"], "dest_schema": "landing"}},
    })
    _dbt_and_lineage(root, defs, "dbt_clickhouse")
    return defs


def _mssql_project(root: Path) -> Path:
    """dlt SQL Server -> ClickHouse, dbt on ClickHouse, lineage."""
    defs = _new_defs(root)
    _component_yaml(defs / "a_dlt", "dag_tools.components.dlt_pipeline.DltPipelineComponent", {
        "source_config": {
            "type": "sql_database", "drivername": "mssql+pyodbc",
            "host": "127.0.0.1", "port": 51433, "username": "sa", "password": "Char-pass-1",
            "database": "char_ms", "schema": "yard",
            "driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes",
        },
        "dest_config": CLICKHOUSE_DEST,
        "pipelines": {"yard_landing": {"sources": ["cranes", "GateLogs"], "dest_schema": "yard"}},
    })
    _dbt_and_lineage(root, defs, "dbt_mssql")
    return defs


S3_BUCKET = "char-dock"


def _s3_seed() -> None:
    """The bucket and two parquet folders, written through boto3 to SeaweedFS. The folder
    `DockShifts` is mixed case on purpose, as in postgres_seed.sql: without one, a case
    difference between publishers could not show up."""
    import io

    import boto3
    import pyarrow as pa
    import pyarrow.parquet as pq

    client = boto3.client(
        "s3", endpoint_url=S3_ENDPOINT, aws_access_key_id="char",
        aws_secret_access_key="char-secret-1", region_name="us-east-1",
    )
    try:
        client.create_bucket(Bucket=S3_BUCKET)
    except client.exceptions.BucketAlreadyOwnedByYou:
        pass
    tables = {
        "crates": pa.table({
            "crate_id": pa.array([1, 2, 3], pa.int32()),
            "berth": ["north", "south", "north"],
            "weight_kg": [120.5, 80.0, 45.25],
        }),
        "DockShifts": pa.table({
            "shift_id": pa.array([1, 2], pa.int32()),
            "crew": ["alpha", "bravo"],
            "berth": ["north", "south"],
        }),
    }
    for name, table in tables.items():
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        client.put_object(Bucket=S3_BUCKET, Key=f"char_src/harbor/{name}/part-0.parquet",
                          Body=buffer.getvalue())


def _s3_project(root: Path) -> Path:
    """dlt filesystem (SeaweedFS) -> ClickHouse, dbt on ClickHouse, lineage."""
    _s3_seed()
    defs = _new_defs(root)
    _component_yaml(defs / "a_dlt", "dag_tools.components.dlt_pipeline.DltPipelineComponent", {
        "source_config": {
            "drivername": "filesystem",
            "aws_access_key_id": "char", "aws_secret_access_key": "char-secret-1",
            "endpoint_url": S3_ENDPOINT,
            "database": "char_src", "schema": "harbor",
            "destination": {"bucket_url": f"s3://{S3_BUCKET}"},
        },
        "dest_config": CLICKHOUSE_DEST,
        "pipelines": {"harbor_landing": {"sources": ["crates", "DockShifts"], "dest_schema": "landing"}},
    })
    _dbt_and_lineage(root, defs, "dbt_clickhouse")
    return defs


def _superset_objects() -> None:
    """Superset on the postgres job's dbt models, as someone would build it: a database
    connection to ClickHouse, a physical dataset (`berth_load`) and a virtual one (SQL on
    `crew_berths`), a chart on each, and a dashboard holding both. Made after dag-tools
    has published, so the tables exist; dag-tools publishes nothing to Superset."""
    import requests

    from dag_tools_tests.datahub_characterization import harness

    harness.require_loopback(SUPERSET)
    s = requests.Session()
    login = s.post(f"{SUPERSET}/api/v1/security/login", timeout=60,
                   json={"username": "char", "password": "char", "provider": "db", "refresh": False})
    login.raise_for_status()
    s.headers["Authorization"] = f"Bearer {login.json()['access_token']}"
    csrf = s.get(f"{SUPERSET}/api/v1/security/csrf_token/", timeout=60)
    csrf.raise_for_status()
    s.headers.update({"X-CSRFToken": csrf.json()["result"], "Referer": SUPERSET})

    def call(method: str, path: str, body: Dict[str, Any]) -> int:
        r = s.request(method, f"{SUPERSET}/api/v1/{path}", json=body, timeout=120)
        if r.status_code >= 300:
            pytest.fail(f"Superset {method} {path} gave {r.status_code}: {r.text[:2000]}", pytrace=False)
        return int(r.json().get("id", 0))

    db = call("POST", "database/", {"database_name": "char_house",
                                    "sqlalchemy_uri": "clickhousedb://char:char@clickhouse:8123/char_marts"})
    physical = call("POST", "dataset/", {"database": db, "schema": "char_marts", "table_name": "berth_load"})
    virtual = call("POST", "dataset/", {"database": db, "schema": "char_marts", "table_name": "crew_crates",
                                        "sql": "SELECT crew, crates FROM char_marts.crew_berths"})
    dashboard = call("POST", "dashboard/", {"dashboard_title": "Char harbor", "published": True})

    def chart(name: str, dataset: int, groupby: str) -> int:
        params = {"viz_type": "table", "datasource": f"{dataset}__table", "query_mode": "aggregate",
                  "groupby": [groupby], "metrics": ["count"], "row_limit": 100}
        return call("POST", "chart/", {"slice_name": name, "viz_type": "table", "datasource_id": dataset,
                                       "datasource_type": "table", "params": json.dumps(params),
                                       "dashboards": [dashboard]})

    charts = [chart("Crates per berth", physical, "berth"), chart("Crates per crew", virtual, "crew")]
    position: Dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-1"], "parents": ["ROOT_ID"]},
        "ROW-1": {"type": "ROW", "id": "ROW-1", "children": [f"CHART-{c}" for c in charts],
                  "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}},
    }
    for c in charts:
        position[f"CHART-{c}"] = {"type": "CHART", "id": f"CHART-{c}", "children": [],
                                  "parents": ["ROOT_ID", "GRID_ID", "ROW-1"],
                                  "meta": {"chartId": c, "width": 6, "height": 50}}
    call("PUT", f"dashboard/{dashboard}", {"position_json": json.dumps(position)})
    stored = s.get(f"{SUPERSET}/api/v1/dashboard/{dashboard}", timeout=120)
    stored.raise_for_status()
    if not all(f"CHART-{c}" in (stored.json()["result"].get("position_json") or "") for c in charts):
        pytest.fail(f"Superset did not keep the dashboard layout: {stored.text[:2000]}", pytrace=False)


CLICKHOUSE_HTTP = "http://127.0.0.1:58123/"


def _clickhouse_sql(statement: str) -> None:
    """One statement over ClickHouse's HTTP interface (user and password `char`)."""
    request = urllib.request.Request(CLICKHOUSE_HTTP, data=statement.encode(), method="POST")
    request.add_header("X-ClickHouse-User", "char")
    request.add_header("X-ClickHouse-Key", "char")
    with urllib.request.urlopen(request, timeout=60) as response:
        response.read()


def _dbt_project(root: Path) -> Path:
    """Only dbt on ClickHouse and the lineage component: no dlt, no Postgres, and the dbt
    component has no `datahub_config`, so it runs plain `dbt build` and ingests nothing.
    The baseline is what the sensor alone publishes for dbt assets."""
    _clickhouse_sql("create database if not exists char_dock")
    _clickhouse_sql("create table if not exists char_dock.gate_passes "
                    "(pass_id UInt32, crate_id UInt32) engine = MergeTree order by pass_id")
    _clickhouse_sql("insert into char_dock.gate_passes values (1, 1), (2, 3)")
    defs = _new_defs(root)
    _dbt_and_lineage(root, defs, "dbt_only", own_ingest=False)
    return defs


# The clickhouse job's assets, as a plain Python module in the defs folder: dagster loads
# it as a PythonFileComponent, and because it holds one `Definitions` object, that object
# (assets and the `char_sql` resource) is what the module contributes. Segments of the
# second key are three, with mixed case, on purpose: the SQL IO manager writes it to
# `char_wh.berth_Moorings`. `deps` gives lineage without a read through the IO manager.
CLICKHOUSE_ASSETS = '''\
import dagster as dg
import pandas as pd

from dag_tools.io_managers.sql import ConfigurableSQLIOManager, SQLConfig


@dg.asset(key=["char_wh", "yard_tallies"], io_manager_key="char_sql")
def yard_tallies() -> pd.DataFrame:
    return pd.DataFrame({"tally_id": [1, 2, 3], "berth": ["north", "north", "east"], "crates": [12, 7, 30]})


@dg.asset(key=["char_wh", "berth", "Moorings"], deps=[dg.AssetKey(["char_wh", "yard_tallies"])],
          io_manager_key="char_sql")
def berth_moorings() -> pd.DataFrame:
    return pd.DataFrame({"berth": ["north", "east"], "lines": [4, 6]})


defs = dg.Definitions(
    assets=[yard_tallies, berth_moorings],
    resources={
        "char_sql": ConfigurableSQLIOManager(config=SQLConfig(
            protocol="clickhousedb", host="127.0.0.1", port=58123, database="char_wh",
            username="char", password="char", write_style="append",
        )),
    },
)
'''


def _clickhouse_tables() -> None:
    """Create the two tables dag-tools writes. `to_sql` with `replace` would issue a CREATE
    TABLE without an ENGINE, which ClickHouse refuses; with `append` into a table that
    exists it only inserts. The IO manager does not pass `index=False`, so pandas also
    writes its `index` column."""
    _clickhouse_sql("create database if not exists char_wh")
    _clickhouse_sql("create table if not exists char_wh.yard_tallies "
                    "(`index` Int64, tally_id Int64, berth String, crates Int64) "
                    "engine = MergeTree order by tuple()")
    _clickhouse_sql("create table if not exists char_wh.berth_Moorings "
                    "(`index` Int64, berth String, lines Int64) engine = MergeTree order by tuple()")


def _clickhouse_defs(root: Path) -> Path:
    """The two assets, the SQL IO manager resource and the lineage component; no server
    is contacted."""
    defs = _new_defs(root)
    (defs / "a_assets.py").write_text(CLICKHOUSE_ASSETS)
    _lineage_component(defs)
    return defs


def _clickhouse_project(root: Path) -> Path:
    """ClickHouse is the only server: dag-tools writes it through its SQL IO manager
    (`clickhousedb`), the sensor publishes, and only the ClickHouse recipe runs."""
    _clickhouse_tables()
    return _clickhouse_defs(root)


PROJECTS = {"postgres": _postgres_project, "mssql": _mssql_project, "superset": _postgres_project,
            "dbt": _dbt_project, "s3": _s3_project, "clickhouse": _clickhouse_project}
# What a job builds beside DataHub after dag-tools has published and the baseline is read.
AFTER_BASELINE = {"superset": _superset_objects}


def _dbt_artifacts(work: Path) -> Dict[str, Any]:
    """The dbt recipe reads the project's manifest and catalog. The manifest is there
    after dag-tools' build; the catalog comes from `dbt docs generate`, run here."""
    project = work / "dbt_only"
    env = dict(os.environ, DBT_PROFILES_DIR=str(project))
    docs = subprocess.run(
        ["dbt", "docs", "generate", "--project-dir", str(project), "--profiles-dir", str(project)],
        env=env, capture_output=True, text=True,
    )
    if docs.returncode != 0:
        pytest.fail("dbt docs generate failed:\n" + (docs.stdout + docs.stderr)[-4000:], pytrace=False)
    return {"manifest_path": str(project / "target" / "manifest.json"),
            "catalog_path": str(project / "target" / "catalog.json")}


# Settings a recipe can only have at runtime, per job: merged into the base of every row.
RUNTIME_BASE: Dict[str, Callable[[Path], Dict[str, Any]]] = {"dbt": _dbt_artifacts}
# Entities whose emitted references are recorded. Superset datasets too: the upstream a
# Superset dataset names may not be in the catalog, and then no edge shows.
REFERENCE_TYPES = {"superset": ("chart", "dashboard", "dataset")}
# Recipe source types that read the catalog while they run, so their file-sink pass is
# given the same DataHub as a graph. dbt does: its default write semantics is PATCH, and
# dag-tools' own dbt ingest sets none, so the default is what is characterized.
NEEDS_GRAPH = {"dbt"}
# Jobs whose rows must each start from the baseline again after the rollback is recorded.
# A rollback soft-deletes the target-platform entities a dbt row created; the next row's
# PATCH writes no status, so they stay hidden and the row never settles. The rows are
# compared from the same baseline, so the recipe-only entities, and any the rollback left
# behind, are hard-deleted between rows; anything dag-tools published is never touched.
RESTORE_BETWEEN_ROWS = {"dbt"}


def _publish_with_dag_tools(defs_dir: Path, monkeypatch: pytest.MonkeyPatch) -> Dict[str, Any]:
    import dagster as dg
    from dagster.components import build_component_defs

    from dag_tools_tests.datahub_characterization import harness

    monkeypatch.syspath_prepend(str(defs_dir.parent.parent))
    defs = build_component_defs(defs_dir)
    sensors = list(defs.sensors or [])
    assert len(sensors) == 1, f"expected the lineage component's one sensor, got {[s.name for s in sensors]}"
    sensor = sensors[0]

    sent = _spy_on_the_emitter(monkeypatch)
    instance = dg.DagsterInstance.ephemeral()
    # First tick: a run-status sensor with no cursor only sets its cursor.
    # definitions: the plugin's multi-asset sensor needs the repository; repository_name stays
    # None, which is how a run-status sensor matches a run from execute_in_process.
    first = dg.build_sensor_context(instance=instance, definitions=defs)
    sensor(first)
    job = defs.resolve_implicit_global_asset_job_def()
    result = job.execute_in_process(instance=instance, raise_on_error=False)
    second = dg.build_sensor_context(instance=instance, cursor=first.cursor, definitions=defs)
    sensor(second)

    graph = defs.resolve_asset_graph()
    keys = sorted("/".join(k.path) for k in graph.get_all_asset_keys())
    # Upstream URNs each asset declares on its definition (`datahub.inputs`), so the record
    # shows which of them the sensor published.
    declared = {"/".join(k.path): harness.urn_list((graph.get(k).metadata or {}).get("datahub.inputs"))
                for k in graph.get_all_asset_keys()}
    failures = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    if not result.success:
        # Not a characterization: the chain did not run, so there is nothing to record.
        lines = [f"{e.step_key}: {e.event_specific_data.error.message[:1500]}" for e in failures]
        pytest.fail("dag-tools' run failed before anything could be recorded:\n" + "\n".join(lines),
                    pytrace=False)
    failed = sorted(e.step_key or "" for e in failures)
    published = sent["urns"] | {d for _, d in sent["inputs"]} | {d for _, d in sent["outputs"]}
    datasets = sorted(u for u in sent["urns"] if u.startswith("urn:li:dataset:"))
    # Other entities by type only: run-instance URNs carry a run id and differ every run.
    others = sorted({u.split(":")[2] for u in sent["urns"] if not u.startswith("urn:li:dataset:")})
    return {"dagster_assets": keys, "run_success": result.success, "failed_steps": failed,
            "sensor_emitted_datasets": datasets, "sensor_emitted_other_types": others,
            # Datasets named in the jobs' input and output lineage.
            "sensor_job_inputs": sorted({d for _, d in sent["inputs"]}),
            "sensor_job_outputs": sorted({d for _, d in sent["outputs"]}),
            "declared_inputs": {k: {u: ("published" if u in published else "not published") for u in urns}
                                for k, urns in sorted(declared.items()) if urns}}


def _spy_on_the_emitter(monkeypatch: pytest.MonkeyPatch) -> Dict[str, set]:
    """Records the entity URNs the lineage sensor hands DataHub's emitter, and passes every
    call through unchanged. The dbt component's own `datahub ingest` runs in a subprocess,
    so it is not seen here."""
    from datahub.emitter.rest_emitter import DataHubRestEmitter

    sent: Dict[str, set] = {"urns": set(), "inputs": set(), "outputs": set()}

    def edges(aspect: Any, plain: str, with_edges: str) -> List[str]:
        urns = list(getattr(aspect, plain, None) or [])
        urns += [e.destinationUrn for e in getattr(aspect, with_edges, None) or []]
        return [u for u in urns if isinstance(u, str)]

    def note(item: Any) -> None:
        snapshot = getattr(item, "proposedSnapshot", None)
        urn = getattr(item, "entityUrn", None) or getattr(snapshot, "urn", None)
        if not isinstance(urn, str):
            return
        sent["urns"].add(urn)
        aspects = [getattr(item, "aspect", None), *(getattr(snapshot, "aspects", None) or [])]
        for aspect in aspects:
            if type(aspect).__name__ == "DataJobInputOutputClass":
                sent["inputs"].update((urn, d) for d in edges(aspect, "inputDatasets", "inputDatasetEdges"))
                sent["outputs"].update((urn, d) for d in edges(aspect, "outputDatasets", "outputDatasetEdges"))

    # The emitter's own parameter names; callers pass them by keyword too.
    param = {"emit_mcp": "mcp", "emit_mce": "mce", "emit_mcps": "mcps"}

    def wrap(name: str) -> None:
        original = getattr(DataHubRestEmitter, name)

        def passthrough(self: Any, *args: Any, **kwargs: Any) -> Any:
            item = args[0] if args else kwargs.get(param[name])
            if name == "emit_mcps" and item is not None:
                item = list(item)
                if args:
                    args = (item, *args[1:])
                else:
                    kwargs[param[name]] = item
            for one in (item or []) if name == "emit_mcps" else [item]:
                note(one)
            return original(self, *args, **kwargs)

        monkeypatch.setattr(DataHubRestEmitter, name, passthrough)

    for name in ("emit_mcp", "emit_mce", "emit_mcps"):
        wrap(name)
    return sent


# --- reading DataHub -------------------------------------------------------------

def _reader() -> Any:
    from dag_tools.datahub_audit.client import GraphQLReader
    return GraphQLReader(GMS, None, max_rps=20.0)


def _settled(present: Any = (), absent: Any = ()) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
    from dag_tools.datahub_audit.audit import read_catalog
    from dag_tools_tests.datahub_characterization import harness

    last: Dict[str, Any] = {}

    def read() -> Dict[str, Any]:
        res = read_catalog(_reader())
        last["records"] = harness.records_by_urn(res)
        return harness.observe(res)

    obs, info = harness.settle_on(read, present=present, absent=absent)
    return obs, last["records"], info


# --- recipes -----------------------------------------------------------------------

def _run_rows(work: Path, baseline: Dict[str, Any], base_records: Dict[str, Any]) -> Dict[str, Any]:
    from dag_tools_tests.datahub_characterization import harness
    from dag_tools_tests.datahub_characterization.rows import JOBS

    cli = _recipe_cli()
    env = harness.cli_env(GMS)
    log = work / "recipes.log"
    out: Dict[str, Any] = {}
    runtime = RUNTIME_BASE[JOB](work) if JOB in RUNTIME_BASE else {}
    for source_type, base_settings, rows in JOBS[JOB]:
        base = {**base_settings, **runtime}
        per_row: Dict[str, Any] = {}
        for name, settings in rows:
            run_id = f"char-{source_type}-{name.replace(' ', '-')}-{uuid.uuid4().hex[:6]}"
            doc = harness.recipe_document(source_type, {**base, **settings}, GMS, run_id,
                                          pipeline_name=f"char-{source_type}")
            # First to a file: exactly which dataset URNs this row emits.
            sink = work / f"{run_id}.sink.json"
            to_file = harness.write_recipe(work / f"{run_id}.file.json", harness.file_sink_document(
                doc, sink, graph_server=GMS if source_type in NEEDS_GRAPH else None))
            harness.run_cli(harness.ingest_command(cli, to_file), env, log)
            emitted = harness.emitted_dataset_urns(sink)
            references = harness.emitted_references(sink, REFERENCE_TYPES.get(JOB, ("chart", "dashboard")))
            # Then into DataHub: what that does to the catalog dag-tools published.
            recipe = harness.write_recipe(work / f"{run_id}.json", doc)
            harness.run_cli(harness.ingest_command(cli, recipe), env, log)
            after, after_records, settled = _settled(present=emitted)
            row = harness.delta(baseline, after, after_records, base_records)
            row["settled"] = settled
            row["emitted"] = {u: ("also published by dag-tools" if u in base_records else "recipe only")
                              for u in emitted}
            if references:
                row["emitted_references"] = references
            harness.run_cli(harness.rollback_command(cli, run_id), env, log)
            recipe_only = [u for u in emitted if u not in base_records]
            rolled, rolled_records, rolled_settled = _settled(absent=recipe_only)
            row["after_rollback"] = harness.delta(baseline, rolled, rolled_records, base_records)
            row["after_rollback"]["settled"] = rolled_settled
            left = [u for u in row["after_rollback"].get("added_datasets", []) if u not in base_records]
            restore = sorted({*recipe_only, *left})
            if JOB in RESTORE_BETWEEN_ROWS and restore:
                urn_file = work / f"{run_id}.restore.txt"
                urn_file.write_text("\n".join(restore) + "\n", encoding="utf-8")
                harness.run_cli(harness.hard_delete_command(cli, urn_file), env, log)
            row["settings"] = settings
            per_row[name] = row
        out[source_type] = per_row
    return out


def test_record_what_datahub_holds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from dag_tools_tests.datahub_characterization import harness

    harness.require_loopback(GMS)
    assert JOB in PROJECTS, f"unknown job {JOB!r}"
    _check_recipe_keys()

    empty, _, _ = _settled()
    assert not empty["datasets"], (
        "the DataHub is not empty before dag-tools publishes; a characterization needs a fresh one: "
        + ", ".join(d["urn"] for d in empty["datasets"][:10])
    )

    defs_dir = PROJECTS[JOB](tmp_path)
    publish = _publish_with_dag_tools(defs_dir, monkeypatch)
    # Every dataset the sensor sent, or named in its jobs' lineage, must be indexed before
    # the baseline is taken.
    present = {*publish["sensor_emitted_datasets"], *publish["sensor_job_inputs"],
               *publish["sensor_job_outputs"]}
    baseline, base_records, base_settled = _settled(present=present)
    if JOB in AFTER_BASELINE:
        AFTER_BASELINE[JOB]()

    observed: Dict[str, Any] = {
        "job": JOB,
        "server": SERVER_TAG,
        "client": _client_version(sys.executable),
        "recipe_client": _client_version(str(_recipe_cli().parent / "python")),
        "dagtools": {**publish, **baseline, "settled": base_settled},
        "recipes": _run_rows(tmp_path, baseline, base_records),
    }

    recorded = HERE / "recorded" / f"{JOB}.{SERVER_KEY}.json"
    message = harness.compare_recording(recorded, observed, Path(OUT) if OUT else None)
    if message is not None:
        info = None
        if recorded.is_file():
            info = harness.server_info(json.loads(recorded.read_text()), observed)
        pytest.fail((info + "\n" if info else "") + message, pytrace=False)
