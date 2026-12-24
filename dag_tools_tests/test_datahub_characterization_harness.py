import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pytest

from dag_tools.datahub_audit.audit import DatasetRecord, ReadResult
from dag_tools_tests.datahub_characterization import harness as h


def rec(name, env="PROD", platform="postgres", instance=None, described=True, urn=None):
    return DatasetRecord(
        urn=urn or f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},{env})",
        platform=platform, name=name, env=env, instance=instance, described=described)


def result(records, edges=(), extra=(), warnings=()):
    return ReadResult(list(records), list(edges), list(extra), list(warnings))


@pytest.mark.parametrize("url", ["http://127.0.0.1:8080", "http://localhost:8080", "http://[::1]:8080"])
def test_loopback_accepted(url):
    h.require_loopback(url)


@pytest.mark.parametrize("url", ["http://10.0.0.5:8080", "http://gms.example.invalid:8080"])
def test_loopback_refused(url):
    with pytest.raises(h.HarnessError, match="not a loopback address"):
        h.require_loopback(url)


def test_observe_sorts_dedups_and_audits():
    a, b = rec("zeta.t"), rec("alpha.t")
    twin = rec("alpha.t", env="DEV")
    res = result([a, b, b], [("y", "x"), ("a", "b"), ("a", "b")], extra=[twin])
    obs = h.observe(res)
    assert [d["urn"] for d in obs["datasets"]] == sorted({a.urn, b.urn, twin.urn})
    assert obs["edges"] == [["a", "b"], ["y", "x"]]
    assert len(obs["split_groups"]) == 1
    assert obs["split_groups"][0]["differs_in"] == ["env"]
    assert set(h.records_by_urn(res)) == {a.urn, b.urn, twin.urn}
    assert obs["non_dataset_upstreams"] == 0


def test_observe_records_job_upstreams():
    res = result([rec("alpha.t")])
    res.non_dataset_upstreams = 2
    assert h.observe(res)["non_dataset_upstreams"] == 2


def test_observe_skips_absent():
    gone = rec("gone.t")
    gone.present = False
    assert h.observe(result([gone]))["datasets"] == []


def _delta(base_recs, after_recs, base_edges=(), after_edges=()):
    br, ar = result(base_recs, base_edges), result(after_recs, after_edges)
    return h.delta(h.observe(br), h.observe(ar), h.records_by_urn(ar), h.records_by_urn(br))


def test_delta_added_removed_edges_no_counterpart():
    old, gone, new = rec("a.t"), rec("b.t"), rec("c.t")
    d = _delta([old, gone], [old, new], [("x", "y")], [("x", "y"), ("p", "q")])
    assert d["added_datasets"] == [new.urn]
    assert d["removed_datasets"] == [gone.urn]
    assert d["added_edges"] == [["p", "q"]]
    assert d["counterparts"] == {new.urn: "no counterpart"}
    assert d["shared_datasets"] == []


def test_delta_counterpart_env_and_case():
    base = rec("sales.orders")
    env_twin = rec("sales.orders", env="DEV")
    case_twin = rec("Sales.Orders")
    d = _delta([base], [base, env_twin, case_twin])
    assert d["counterparts"][env_twin.urn] == {"baseline_urns": [base.urn], "differs_in": ["env"]}
    assert d["counterparts"][case_twin.urn]["differs_in"] == ["case"]


def test_delta_described_changed():
    before, after = rec("a.t", described=False), rec("a.t", described=True)
    d = _delta([before], [after])
    assert d["shared_datasets"] == [
        {"urn": before.urn, "described_before": False, "described_after": True}]
    assert d["added_datasets"] == []


def test_canonical_stable():
    assert h.canonical({"a": 1, "b": [1, 2]}) == h.canonical({"b": [1, 2], "a": 1})
    assert h.canonical({}).endswith("\n")


class Clock:
    def __init__(self):
        self.now = 0.0

    def sleep(self, s):
        self.now += s

    def __call__(self):
        return self.now


def test_settle_second_equal_read():
    clock = Clock()
    calls: List[int] = []

    def read():
        calls.append(1)
        return {"datasets": [], "edges": []}

    assert h.settle(read, sleep=clock.sleep, clock=clock) == {"datasets": [], "edges": []}
    assert len(calls) == 2


def test_settle_after_change():
    clock = Clock()
    seq = iter([{"v": 1}, {"v": 2}, {"v": 2}])
    assert h.settle(lambda: next(seq), sleep=clock.sleep, clock=clock) == {"v": 2}


def test_settle_cap():
    clock = Clock()
    n = iter(range(1000))

    def read():
        return {"datasets": [1] * next(n), "edges": []}

    with pytest.raises(h.HarnessError, match="120"):
        h.settle(read, interval=3.0, cap=120.0, sleep=clock.sleep, clock=clock)


def test_settle_read_error_propagates():
    def read():
        raise ValueError("boom")

    with pytest.raises(ValueError):
        h.settle(read, sleep=lambda s: None)


def test_recipe_document():
    doc = h.recipe_document("demo", {"k": 1}, "http://localhost:8080", "run1", "pipe")
    assert doc == {"pipeline_name": "pipe", "run_id": "run1",
                   "source": {"type": "demo", "config": {"k": 1}},
                   "sink": {"type": "datahub-rest", "config": {"server": "http://localhost:8080"}}}
    with pytest.raises(h.HarnessError):
        h.recipe_document("demo", {}, "http://10.0.0.5:8080", "r", "p")


def test_write_recipe_and_commands(tmp_path):
    p = h.write_recipe(tmp_path / "r.yml", {"b": 1})
    assert p.read_text() == h.canonical({"b": 1})
    assert h.ingest_command(Path("cli"), p) == ["cli", "ingest", "-c", str(p)]
    assert h.rollback_command(Path("cli"), "r1") == ["cli", "ingest", "rollback", "--run-id", "r1", "-f"]


def test_cli_env():
    env = h.cli_env("http://localhost:8080", {"DATAHUB_GMS_TOKEN": "x", "KEEP": "1"})
    assert "DATAHUB_GMS_TOKEN" not in env
    assert env["DATAHUB_TELEMETRY_ENABLED"] == "false"
    assert env["DATAHUB_GMS_URL"] == "http://localhost:8080"
    assert env["KEEP"] == "1"
    with pytest.raises(h.HarnessError):
        h.cli_env("http://10.0.0.5:8080", {})


def test_run_cli(tmp_path):
    log = tmp_path / "sub" / "log.txt"
    h.run_cli([sys.executable, "-c", "print('fine')"], {}, log)
    assert "fine" in log.read_text()
    with pytest.raises(h.HarnessError) as ei:
        h.run_cli([sys.executable, "-c", "import sys; print('x'); sys.exit(3)"], {}, log)
    msg = str(ei.value)
    assert "3" in msg and str(log) in msg and "x" in msg


def test_compare_missing(tmp_path):
    msg = h.compare_recording(tmp_path / "rec.json", {"a": 1}, None)
    assert "no recording at" in msg and "DAGTOOLS_CHAR_OUT unset" in msg
    msg = h.compare_recording(tmp_path / "rec.json", {"a": 1}, tmp_path / "out")
    assert str(tmp_path / "out" / "rec.json") in msg


def test_compare_equal_writes_observed(tmp_path):
    rec_file = tmp_path / "rec.json"
    rec_file.write_text(h.canonical({"a": 1}))
    assert h.compare_recording(rec_file, {"a": 1}, tmp_path / "out") is None
    assert (tmp_path / "out" / "rec.json").read_text() == h.canonical({"a": 1})


def test_compare_different(tmp_path):
    rec_file = tmp_path / "rec.json"
    rec_file.write_text(h.canonical({"a": 1}))
    msg = h.compare_recording(rec_file, {"a": 2}, None)
    assert msg.startswith("changed:") and '"a": 2' in msg


def test_compare_cap(tmp_path):
    rec_file = tmp_path / "rec.json"
    rec_file.write_text(h.canonical({"v": list(range(1000))}))
    msg = h.compare_recording(rec_file, {"v": list(range(1000, 2000))}, None)
    assert "more diff lines cut" in msg
    assert len(msg.splitlines()) <= 402


def test_server_info():
    assert h.server_info({"server": "1", "client": "2"}, {"server": "1", "client": "2"}) is None
    msg = h.server_info({"server": "1", "client": "2"}, {"server": "1", "client": "3"})
    assert "client" in msg and "2 -> 3" in msg and "server" not in msg


def test_file_sink_document_keeps_the_source_and_writes_to_a_file(tmp_path):
    doc = h.recipe_document("postgres", {"database": "quarry"}, "http://127.0.0.1:8080", "r1", "p")
    f = h.file_sink_document(doc, tmp_path / "out.json")
    assert f["source"] == doc["source"]
    assert f["sink"] == {"type": "file", "config": {"filename": str(tmp_path / "out.json")}}
    assert f["run_id"] == "r1-file" and doc["sink"]["type"] == "datahub-rest"
    assert "datahub_api" not in f


def test_file_sink_document_can_name_a_loopback_graph(tmp_path):
    doc = h.recipe_document("dbt", {"target_platform": "clickhouse"}, "http://127.0.0.1:8080", "r1", "p")
    f = h.file_sink_document(doc, tmp_path / "out.json", graph_server="http://127.0.0.1:8080")
    assert f["datahub_api"] == {"server": "http://127.0.0.1:8080"}
    assert f["sink"]["type"] == "file" and "datahub_api" not in doc
    with pytest.raises(h.HarnessError, match="not a loopback address"):
        h.file_sink_document(doc, tmp_path / "out.json", graph_server="http://datahub.example:8080")


def test_hard_delete_command_names_a_file_and_never_prompts(tmp_path):
    argv = h.hard_delete_command(Path("/v/bin/datahub"), tmp_path / "urns.txt")
    assert argv[1:4] == ["delete", "by-filter", "--urn-file"]
    assert "--hard" in argv and "-f" in argv and str(tmp_path / "urns.txt") in argv


def test_emitted_dataset_urns_counts_entities_not_upstreams(tmp_path):
    a = "urn:li:dataset:(urn:li:dataPlatform:postgres,quarry.yard.stones,PROD)"
    b = "urn:li:dataset:(urn:li:dataPlatform:postgres,quarry.yard.Pebbles,PROD)"
    up = "urn:li:dataset:(urn:li:dataPlatform:postgres,quarry.yard.sand,PROD)"
    events = [
        {"entityType": "dataset", "entityUrn": a, "aspectName": "status"},
        {"proposedSnapshot": {"com.linkedin.pegasus2avro.metadata.snapshot.DatasetSnapshot": {
            "urn": b, "aspects": [{"com.linkedin.pegasus2avro.dataset.UpstreamLineage": {
                "upstreams": [{"dataset": up, "type": "TRANSFORMED"}]}}]}}},
        {"entityType": "container", "entityUrn": "urn:li:container:abc"},
        {"entityType": "dataset", "entityUrn": a, "aspectName": "schemaMetadata"},
    ]
    path = tmp_path / "sink.json"
    path.write_text(json.dumps(events))
    assert h.emitted_dataset_urns(path) == sorted([a, b])


def test_emitted_references_names_what_charts_and_dashboards_point_at(tmp_path):
    ds = "urn:li:dataset:(urn:li:dataPlatform:superset,quarry.yard.sand,PROD)"
    chart = "urn:li:chart:(superset,7)"
    dash = "urn:li:dashboard:(superset,3)"
    up = "urn:li:dataset:(urn:li:dataPlatform:clickhouse,quarry.yard.sand,PROD)"
    events = [
        {"entityType": "chart", "entityUrn": chart, "aspectName": "chartInfo",
         "aspect": {"json": {"inputs": [{"string": ds}],
                             "lastModified": {"created": {"actor": "urn:li:corpuser:x"}}}}},
        {"proposedSnapshot": {"com.linkedin.pegasus2avro.metadata.snapshot.DashboardSnapshot": {
            "urn": dash, "aspects": [{"com.linkedin.pegasus2avro.dashboard.DashboardInfo": {
                "charts": [chart], "title": "t"}}]}}},
        {"entityType": "dataset", "entityUrn": ds, "aspectName": "status"},
        {"entityType": "dataset", "entityUrn": ds, "aspectName": "upstreamLineage",
         "aspect": {"json": {"upstreams": [{"dataset": up, "type": "VIEW"}]}}},
        {"entityType": "container", "entityUrn": "urn:li:container:abc", "aspect": {"json": {"x": ds}}},
        # An aspect that names its own entity: not a reference.
        {"entityType": "chart", "entityUrn": chart, "aspectName": "chartKey", "aspect": {"json": {"urn": chart}}},
    ]
    path = tmp_path / "sink.json"
    path.write_text(json.dumps(events))
    assert h.emitted_references(path) == {chart: [ds], dash: [chart]}
    assert h.emitted_references(path, ("chart", "dashboard", "dataset")) == {chart: [ds], dash: [chart], ds: [up]}


def _obs(*urns: str, removed: Tuple[str, ...] = ()) -> Dict[str, Any]:
    return {"datasets": [{"urn": u, "described": True, "removed": u in removed} for u in urns],
            "edges": []}


def test_settle_on_waits_for_the_present_urns_past_equal_stale_reads():
    clock = Clock()
    seq = iter([_obs(), _obs(), _obs(), _obs("a"), _obs("a"), _obs("a"), _obs("a")])
    obs, info = h.settle_on(lambda: next(seq), present=["a"], sleep=clock.sleep, clock=clock)
    assert obs == _obs("a") and info == {"timed_out": False, "missing": [], "lingering": []}


def test_settle_on_waits_for_absent_urns_to_go_and_counts_removed_as_gone():
    clock = Clock()
    seq = iter([_obs("a", "b"), _obs("a", "b", removed=("b",)), _obs("a"), _obs("a"), _obs("a")])
    obs, info = h.settle_on(lambda: next(seq), absent=["b"], sleep=clock.sleep, clock=clock)
    assert h.live_urns(obs) == {"a"} and not info["timed_out"]


def test_settle_on_holds_while_a_gone_urn_is_listed_removed_and_follows_it_out():
    """The oldest server marks a rolled-back dataset removed, then deletes it."""
    clock = Clock()
    reads = [_obs("a", "b", removed=("b",))] * 6 + [_obs("a")] * 3
    seq = iter(reads)
    obs, info = h.settle_on(lambda: next(seq), absent=["b"], interval=5.0, hold_removed=60.0,
                            sleep=clock.sleep, clock=clock)
    assert obs == _obs("a") and not info["timed_out"]


def test_settle_on_records_a_gone_urn_that_stays_listed_removed_after_the_hold():
    clock = Clock()
    calls: List[int] = []

    def read():
        calls.append(1)
        return _obs("a", "b", removed=("b",))

    obs, info = h.settle_on(read, absent=["b"], interval=5.0, hold_removed=60.0,
                            sleep=clock.sleep, clock=clock)
    assert obs == _obs("a", "b", removed=("b",))
    assert info == {"timed_out": False, "missing": [], "lingering": []}
    assert len(calls) == 13  # equal reads from t=0 to t=60


def test_settle_on_waits_out_an_absent_urn_still_live_through_equal_reads():
    """Search lags a rollback: the recipe-only URN stays live, not marked removed, and the
    reads agree for longer than the hold. That is the old state, not a settled one."""
    clock = Clock()
    seq = iter([_obs("a", "b")] * 8 + [_obs("a")] * 3)
    obs, info = h.settle_on(lambda: next(seq), absent=["b"], interval=5.0, hold_removed=20.0,
                            sleep=clock.sleep, clock=clock)
    assert obs == _obs("a")
    assert "b" not in h.live_urns(obs) and info == {"timed_out": False, "missing": [], "lingering": []}


def test_settle_on_counts_the_hold_from_when_the_urn_is_listed_removed():
    """Live past the hold, then marked removed, then deleted: the hold starts at the removal,
    so the removed listing is followed out instead of being returned."""
    clock = Clock()
    reads = ([_obs("a", "b")] * 7                    # t=0..30, live
             + [_obs("a", "b", removed=("b",))] * 4  # t=35..50, marked removed
             + [_obs("a")] * 3)                      # t=55..65, gone
    seq = iter(reads)
    obs, info = h.settle_on(lambda: next(seq), absent=["b"], interval=5.0, hold_removed=20.0,
                            sleep=clock.sleep, clock=clock)
    assert obs == _obs("a") and not info["timed_out"]
    assert clock() == 65.0


def test_settle_on_needs_stable_equal_reads():
    clock = Clock()
    calls: List[int] = []

    def read():
        calls.append(1)
        return _obs("a")

    h.settle_on(read, present=["a"], stable=3, sleep=clock.sleep, clock=clock)
    assert len(calls) == 3


def test_settle_on_cap_returns_what_it_saw_and_says_so():
    clock = Clock()
    obs, info = h.settle_on(lambda: _obs("x", "b"), present=["a"], absent=["b"],
                            interval=5.0, cap=30.0, sleep=clock.sleep, clock=clock)
    assert obs == _obs("x", "b")
    assert info == {"timed_out": True, "missing": ["a"], "lingering": ["b"]}


def test_delta_keeps_datasets_marked_removed_apart():
    base, kept = rec("a.t"), rec("b.t")
    new_gone, kept_gone = rec("c.t"), rec("b.t")
    new_gone.removed = True
    kept_gone.removed = True
    d = _delta([base, kept], [base, kept_gone, new_gone])
    assert d["added_datasets"] == []
    assert d["added_marked_removed"] == [new_gone.urn]
    assert d["baseline_marked_removed"] == [kept.urn]
    assert d["counterparts"] == {}


def test_spy_passes_keyword_and_positional_calls_through(monkeypatch):
    from datahub.emitter.mcp import MetadataChangeProposalWrapper
    from datahub.emitter.rest_emitter import DataHubRestEmitter
    from datahub.metadata.schema_classes import DataJobInputOutputClass, StatusClass

    from dag_tools_tests.test_datahub_characterization import _spy_on_the_emitter

    seen: List[Tuple[str, Any, Any]] = []
    monkeypatch.setattr(DataHubRestEmitter, "emit_mcp",
                        lambda self, *a, **k: seen.append(("mcp", a, k)))
    monkeypatch.setattr(DataHubRestEmitter, "emit_mcps",
                        lambda self, *a, **k: seen.append(("mcps", a, k)) or 0)
    sent = _spy_on_the_emitter(monkeypatch)

    ds_a = "urn:li:dataset:(urn:li:dataPlatform:dagster,s.a,PROD)"
    ds_b = "urn:li:dataset:(urn:li:dataPlatform:dagster,s.b,PROD)"
    job = "urn:li:dataJob:(urn:li:dataFlow:(dagster,flow,PROD),step)"
    status = MetadataChangeProposalWrapper(entityUrn=ds_a, aspect=StatusClass(removed=False))
    lineage = MetadataChangeProposalWrapper(
        entityUrn=job, aspect=DataJobInputOutputClass(inputDatasets=[ds_a], outputDatasets=[ds_b]))
    emitter = object.__new__(DataHubRestEmitter)
    emitter.emit_mcp(mcp=status)
    emitter.emit_mcp(lineage)
    emitter.emit_mcps(mcps=iter([status]))

    assert [s[0] for s in seen] == ["mcp", "mcp", "mcps"]
    assert seen[0][2] == {"mcp": status} and seen[1][1] == (lineage,)
    assert seen[2][2] == {"mcps": [status]}
    assert sent["urns"] == {ds_a, job}
    assert sent["inputs"] == {(job, ds_a)}
    assert sent["outputs"] == {(job, ds_b)}


def test_urn_list_reads_datahub_inputs_in_any_wrapper():
    import dagster as dg
    a = "urn:li:dataset:(urn:li:dataPlatform:postgres,quarry.yard.sand,PROD)"
    b = "urn:li:dataset:(urn:li:dataPlatform:postgres,quarry.yard.gravel,PROD)"
    assert h.urn_list([a, b]) == [b, a]
    assert h.urn_list(dg.MetadataValue.json([a])) == [a]
    assert h.urn_list(dg.MetadataValue.text(a)) == [a]
    assert h.urn_list(None) == []
    assert h.urn_list({"x": a}) == []


def test_clickhouse_project_defs_build_without_a_server(tmp_path, monkeypatch):
    """The clickhouse job's defs: two assets on the SQL IO manager resource and the one
    lineage sensor. Built from `_clickhouse_defs`, which contacts nothing."""
    from dagster import AssetKey
    from dagster.components import build_component_defs

    from dag_tools.io_managers.sql import ConfigurableSQLIOManager
    from dag_tools_tests.test_datahub_characterization import _clickhouse_defs

    defs_dir = _clickhouse_defs(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        defs = build_component_defs(defs_dir)
    except TypeError as exc:
        # Matched on the error, not a version: on the compat-floor Dagster the
        # loader adds a default to the lineage component's default_factory list
        # fields and pydantic refuses the pair, so its component.yaml does not load.
        if "cannot specify both default and default_factory" not in str(exc):
            raise
        pytest.skip(f"this Dagster cannot load the lineage component from YAML: {exc}")
    keys = set(defs.resolve_asset_graph().get_all_asset_keys())
    assert AssetKey(["char_wh", "yard_tallies"]) in keys
    assert AssetKey(["char_wh", "berth", "Moorings"]) in keys
    resource = (defs.resources or {})["char_sql"]
    assert isinstance(resource, ConfigurableSQLIOManager)
    assert resource.config.protocol == "clickhousedb"
    assert len(list(defs.sensors or [])) == 1


# --- the recipe-key check ------------------------------------------------------------
# `_check_recipe_keys` runs in the live job only, against the recipe venv. These tests point
# it at this venv, which has DataHub's AWS config but not the s3 plugin, so the top-level
# branch is exercised with `AwsConnectionConfig` standing in for the source config.

AWS_UNDER_KEY = ("aws_config", "datahub.ingestion.source.aws.aws_common", "AwsConnectionConfig")
AWS_AT_TOP = ("", "datahub.ingestion.source.aws.aws_common", "AwsConnectionConfig")


@pytest.fixture
def char(monkeypatch: pytest.MonkeyPatch):
    import dag_tools_tests.test_datahub_characterization as char

    scripts = Path(sys.executable).parent
    cli = next((p for p in (scripts / "datahub", scripts / "datahub.exe") if p.is_file()), None)
    if cli is None:
        pytest.fail(f"no datahub CLI beside {sys.executable}", pytrace=False)
    monkeypatch.setenv("DAGTOOLS_CHAR_RECIPE_CLI", str(cli))
    monkeypatch.setattr(char, "JOB", "s3")
    return char


def test_recipe_keys_the_real_s3_rows_pass_under_aws_config(char, monkeypatch):
    monkeypatch.setattr(char, "RECIPE_CONFIGS", {"s3": [AWS_UNDER_KEY]})
    char._check_recipe_keys()


def test_recipe_keys_a_misspelt_key_in_the_base_fails(char, monkeypatch):
    from dag_tools_tests.datahub_characterization import rows

    base = {**rows.S3_BASE, "aws_config": {**rows.S3_BASE["aws_config"], "aws_regoin": "x"}}
    monkeypatch.setitem(rows.JOBS, "s3", [("s3", base, rows.S3_ROWS)])
    monkeypatch.setattr(char, "RECIPE_CONFIGS", {"s3": [AWS_UNDER_KEY]})
    with pytest.raises(pytest.fail.Exception, match="aws_regoin"):
        char._check_recipe_keys()


def test_recipe_keys_a_misspelt_key_in_a_row_fails(char, monkeypatch):
    from dag_tools_tests.datahub_characterization import rows

    monkeypatch.setitem(rows.JOBS, "s3", [("s3", rows.S3_BASE, [("r", {"aws_config": {"aws_regoin": "x"}})])])
    monkeypatch.setattr(char, "RECIPE_CONFIGS", {"s3": [AWS_UNDER_KEY]})
    with pytest.raises(pytest.fail.Exception, match="aws_regoin"):
        char._check_recipe_keys()


def test_recipe_keys_at_the_top_level_names_only_the_unknown_one(char, monkeypatch):
    from dag_tools_tests.datahub_characterization import rows

    monkeypatch.setitem(rows.JOBS, "s3", [("s3", {"aws_region": "x"}, [("r", {"aws_regoin": "y"})])])
    monkeypatch.setattr(char, "RECIPE_CONFIGS", {"s3": [AWS_AT_TOP]})
    with pytest.raises(pytest.fail.Exception, match=r"\['aws_regoin'\]"):
        char._check_recipe_keys()


def test_recipe_keys_at_the_top_level_pass_when_known(char, monkeypatch):
    from dag_tools_tests.datahub_characterization import rows

    monkeypatch.setitem(rows.JOBS, "s3", [("s3", {"aws_region": "x"}, [("r", {"aws_endpoint_url": "y"})])])
    monkeypatch.setattr(char, "RECIPE_CONFIGS", {"s3": [AWS_AT_TOP]})
    char._check_recipe_keys()


def test_recipe_keys_an_unreadable_config_fails_and_does_not_skip(char, monkeypatch):
    monkeypatch.setattr(char, "RECIPE_CONFIGS", {"s3": [("", "datahub.no_such_module", "X")]})
    with pytest.raises(pytest.fail.Exception, match="could not read the fields of X"):
        char._check_recipe_keys()


def test_recipe_keys_a_job_with_no_listed_config_checks_nothing(char, monkeypatch):
    monkeypatch.setattr(char, "JOB", "dbt")
    monkeypatch.setattr(char, "RECIPE_CONFIGS", {"s3": [("", "datahub.no_such_module", "X")]})
    char._check_recipe_keys()


def test_recipe_keys_are_checked_before_the_job_touches_datahub(char, monkeypatch, tmp_path):
    """The live test calls the check first: here it raises, and nothing after it may run
    (the next step would read the default DataHub address, where nothing listens)."""

    class Checked(Exception):
        pass

    def check() -> None:
        raise Checked

    monkeypatch.setattr(char, "_check_recipe_keys", check)
    with pytest.raises(Checked):
        char.test_record_what_datahub_holds(tmp_path, monkeypatch)
