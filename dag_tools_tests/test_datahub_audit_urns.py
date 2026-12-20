"""dagtools datahub audit-urns: fake transport, invented names only."""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest
from typer.testing import CliRunner

import dag_tools.datahub_audit.client as client_mod
from dag_tools.datahub_audit import queries
from dag_tools.datahub_audit.audit import audit, read_catalog
from dag_tools.datahub_audit.client import GraphQLReader, ReadError
from dag_tools.datahub_audit.normalize import FILESYSTEM_PLATFORMS
from dag_tools.qual.cli import app

SERVER = "http://gms.invalid:8080"


def urn(platform: str, name: str, env: str = "PROD") -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},{env})"


def node(platform: str, name: str, env: str = "PROD", described: bool = True,
         instance: Optional[str] = None, upstream: Optional[List[str]] = None,
         total: Optional[int] = None) -> Dict[str, Any]:
    ups = upstream or []
    return {
        "urn": urn(platform, name, env), "name": name, "platform": {"name": platform},
        "origin": env,
        "dataPlatformInstance": {"instanceId": instance} if instance else None,
        "properties": {"name": name} if described else None,
        "schemaMetadata": None, "status": {"removed": False},
        "upstream": {"total": total if total is not None else len(ups),
                     "relationships": [{"entity": {"urn": u, "type": "DATASET"}} for u in ups]},
    }


def page(nodes: List[Dict[str, Any]], nxt: Optional[str] = None) -> Dict[str, Any]:
    return {"data": {"scrollAcrossEntities": {
        "nextScrollId": nxt, "searchResults": [{"entity": n} for n in nodes]}}}


class Fake:
    def __init__(self, pages: List[Dict[str, Any]], datasets: Optional[Dict[str, Any]] = None):
        self.pages = list(pages)
        self.datasets = datasets or {}
        self.calls: List[Dict[str, Any]] = []

    def __call__(self, url: str, body: bytes, headers: Dict[str, str]) -> Dict[str, Any]:
        req = json.loads(body)
        self.calls.append({"url": url, "headers": headers, "req": req})
        if req["query"] is queries.GET_DATASET or req["query"] == queries.GET_DATASET:
            return {"data": {"dataset": self.datasets.get(req["variables"]["urn"])}}
        return self.pages.pop(0)


def run(nodes: List[Dict[str, Any]], datasets: Optional[Dict[str, Any]] = None):
    fake = Fake([page(nodes)], datasets)
    res = read_catalog(GraphQLReader(SERVER, None, transport=fake))
    return audit(res.records, res.edges, res.extra_records, res.warnings)


def group(report, platform: str):
    return [g for g in report.split_groups if g["platform"] == platform]


def _assert_owner_only(path: Path) -> None:
    """The report is written 0o600. Windows has no POSIX mode bits, so it is checked on POSIX only."""
    if os.name != "nt":
        assert (path.stat().st_mode & 0o777) == 0o600


# ---- read-only -----------------------------------------------------------


def test_every_query_is_a_query_and_no_mutation_text_exists():
    for q in queries.READ_QUERIES:
        assert q.lstrip().startswith("query")
    pkg = Path(client_mod.__file__).parent
    for f in pkg.glob("*.py"):
        assert "mutation" not in f.read_text().lower(), f.name


def test_the_reader_refuses_a_document_that_is_not_its_constant():
    fake = Fake([])
    reader = GraphQLReader(SERVER, None, transport=fake)
    copy = "".join(list(queries.SCROLL_DATASETS))
    with pytest.raises(ValueError, match="not a read query"):
        reader.read(copy, {})
    with pytest.raises(ValueError):
        reader.read("mutation { x }", {})
    assert fake.calls == []


def test_bearer_header_only_with_a_token_and_never_in_errors():
    fake = Fake([page([])])
    GraphQLReader(SERVER, None, transport=fake).read(queries.SCROLL_DATASETS, {})
    assert "Authorization" not in fake.calls[0]["headers"]
    assert fake.calls[0]["headers"]["Content-Type"] == "application/json"
    fake = Fake([page([])])
    GraphQLReader(SERVER, "s3cr3t", transport=fake).read(queries.SCROLL_DATASETS, {})
    assert fake.calls[0]["headers"]["Authorization"] == "Bearer s3cr3t"

    def bad(url, body, headers):
        return {"errors": [{"message": "denied for s3cr3t"}]}

    with pytest.raises(ReadError) as ei:
        GraphQLReader(SERVER, "s3cr3t", transport=bad).read(queries.SCROLL_DATASETS, {})
    assert "s3cr3t" not in str(ei.value) and "denied" in str(ei.value)


def test_the_report_holds_no_server_or_token():
    report = run([node("postgres", "shop.public.orders"), node("postgres", "public.orders")])
    assert "gms.invalid" not in json.dumps(report.to_dict())


# ---- paging --------------------------------------------------------------

def test_two_pages_are_joined_and_null_scroll_id_stops():
    fake = Fake([page([node("postgres", "shop.public.orders")], "next"),
                 page([node("postgres", "shop.public.customers")], None)])
    res = read_catalog(GraphQLReader(SERVER, None, transport=fake), page_size=1)
    assert len(res.records) == 2 and len(fake.calls) == 2
    assert fake.calls[1]["req"]["variables"]["scrollId"] == "next"


def test_truncated_lineage_is_a_warning():
    n = node("postgres", "shop.public.orders", upstream=[urn("postgres", "shop.public.x")], total=5)
    fake = Fake([page([n])], {})
    res = read_catalog(GraphQLReader(SERVER, None, transport=fake), edge_count=1)
    assert res.warnings and "truncated" in res.warnings[0]


# ---- normalization -------------------------------------------------------

def test_postgres_database_and_case_group_together():
    r = run([node("postgres", "shop.public.Orders"), node("postgres", "public.orders")])
    (g,) = group(r, "postgres")
    assert g["differs_in"] == ["case", "database"] and len(g["urns"]) == 2


def test_clickhouse_keeps_its_database():
    r = run([node("clickhouse", "shop.orders"), node("clickhouse", "crm.orders")])
    assert r.split_groups == []


def test_clickhouse_case_groups():
    r = run([node("clickhouse", "shop.Orders"), node("clickhouse", "shop.orders")])
    (g,) = group(r, "clickhouse")
    assert g["differs_in"] == ["case"]


def test_instance_prefix_is_stripped():
    r = run([node("postgres", "inst1.shop.public.orders", instance="inst1"),
             node("postgres", "shop.public.orders")])
    (g,) = group(r, "postgres")
    assert g["differs_in"] == ["instance"]


def test_env_is_not_in_the_key():
    r = run([node("postgres", "shop.public.orders", "PROD"), node("postgres", "shop.public.orders", "DEV")])
    (g,) = group(r, "postgres")
    assert g["differs_in"] == ["env"]


def test_unknown_platform_keeps_every_segment():
    r = run([node("widgetdb", "a.b.c"), node("widgetdb", "b.c")])
    assert r.split_groups == []


def test_s3_paths_keep_all_segments():
    r = run([node("s3", "bucket/sales/orders"), node("s3", "sales/orders")])
    assert r.split_groups == []


def test_database_differs_with_same_segment_count():
    r = run([node("postgres", "shop.public.orders"), node("postgres", "crm.public.orders")])
    (g,) = group(r, "postgres")
    assert g["differs_in"] == ["database"]


def test_filesystem_list_matches_the_component_list():
    try:
        from dag_tools.components.datahub_lineage.platforms import FILESYSTEM_PLATFORMS as src
    except Exception:  # noqa: BLE001
        pytest.skip("component package not importable here")
    assert list(FILESYSTEM_PLATFORMS) == list(src)


# ---- dead ends -----------------------------------------------------------

def test_edge_to_an_absent_urn_is_a_dead_end_with_its_twin():
    ghost = urn("postgres", "shop.public.orders")
    twin = node("postgres", "public.orders")
    down = node("postgres", "shop.public.report", upstream=[ghost])
    r = run([twin, down])
    (d,) = r.dead_end_edges
    assert d["stub"] == "upstream" and d["group_urns"] == [twin["urn"]]


def test_edge_between_described_datasets_is_not_a_dead_end():
    a = node("postgres", "shop.public.orders")
    b = node("postgres", "shop.public.report", upstream=[a["urn"]])
    assert run([a, b]).dead_end_edges == []


def test_undescribed_end_is_a_stub():
    a = node("postgres", "shop.public.orders", described=False)
    b = node("postgres", "shop.public.report", upstream=[a["urn"]])
    assert run([a, b]).dead_end_edges[0]["stub"] == "upstream"


# ---- rate limit, scope, no telemetry ------------------------------------

def test_the_reader_spaces_requests_by_the_interval():
    now = [100.0]
    slept: List[float] = []

    def sleep(sec: float) -> None:
        slept.append(sec)
        now[0] += sec

    r = GraphQLReader(SERVER, None, transport=Fake([page([]), page([]), page([])]),
                      max_rps=4.0, clock=lambda: now[0], sleep=sleep)
    r.read(queries.SCROLL_DATASETS, {})
    assert slept == []
    now[0] += 0.1
    r.read(queries.SCROLL_DATASETS, {})
    r.read(queries.SCROLL_DATASETS, {})
    assert slept == [pytest.approx(0.15), pytest.approx(0.25)]


def test_max_rps_must_be_positive():
    with pytest.raises(ValueError):
        GraphQLReader(SERVER, None, transport=Fake([]), max_rps=0)


def test_scope_goes_to_the_server_as_one_and_clause():
    fake = Fake([page([])])
    read_catalog(GraphQLReader(SERVER, None, transport=fake), platforms={"postgres", "clickhouse"},
                 domains={"urn:li:domain:sales"})
    assert fake.calls[0]["req"]["variables"]["orFilters"] == [{"and": [
        {"field": "platform", "values": ["urn:li:dataPlatform:clickhouse", "urn:li:dataPlatform:postgres"]},
        {"field": "domains", "values": ["urn:li:domain:sales"]}]}]
    fake = Fake([page([])])
    read_catalog(GraphQLReader(SERVER, None, transport=fake))
    assert fake.calls[0]["req"]["variables"]["orFilters"] is None
    assert "orFilters: $orFilters" in queries.SCROLL_DATASETS


def test_out_of_scope_endpoints_are_fetched_and_counted():
    up = node("clickhouse", "shop.orders")
    a = node("postgres", "shop.public.report", upstream=[up["urn"]])
    fake = Fake([page([a])], {up["urn"]: up})
    res = read_catalog(GraphQLReader(SERVER, None, transport=fake), platforms={"postgres"})
    rep = audit(res.records, res.edges, res.extra_records)
    assert rep.out_of_scope_endpoints == 1 and rep.dead_end_edges == []


def test_the_package_imports_nothing_from_datahub_or_dagster_and_only_the_client_uses_the_network():
    import ast
    pkg = Path(client_mod.__file__).parent
    banned = {"datahub", "dagster", "socket", "http", "requests", "httpx", "aiohttp", "dag_tools"}
    for f in pkg.glob("*.py"):
        for n in ast.walk(ast.parse(f.read_text())):
            mods = []
            if isinstance(n, ast.Import):
                mods = [a.name for a in n.names]
            elif isinstance(n, ast.ImportFrom) and n.module:
                mods = [n.module]
            for m in mods:
                top = m.split(".")[0]
                if top == "dag_tools":
                    assert m.startswith("dag_tools.datahub_audit"), (f.name, m)
                else:
                    assert top not in banned, (f.name, m)
                if m.startswith("urllib"):
                    assert f.name == "client.py", (f.name, m)


# ---- CLI -----------------------------------------------------------------

def _patch(monkeypatch, fake):
    monkeypatch.setattr(client_mod, "default_transport_factory", lambda timeout: fake)


def _audit(tmp_path, *extra):
    out = tmp_path / "r.json"
    res = CliRunner().invoke(app, ["datahub", "audit-urns", "--server", SERVER, "--out", str(out), *extra])
    return res, out


def test_cli_clean_catalog_writes_a_private_report_and_one_summary_line(monkeypatch, tmp_path):
    _patch(monkeypatch, Fake([page([node("postgres", "shop.public.orders")])]))
    res, out = _audit(tmp_path, "--label", "dev")
    assert res.exit_code == 0, res.output
    assert res.output.count("\n") == 1 and "datasets=1" in res.output and str(out) in res.output
    assert "shop" not in res.output.replace(str(out), "")
    _assert_owner_only(out)
    rep = json.loads(out.read_text())
    assert rep["schema_version"] == 1 and rep["label"] == "dev"
    assert rep["counts"]["datasets_read"] == 1 and rep["datasets"][0]["key"] == "public.orders"
    assert "gms.invalid" not in out.read_text()


def test_cli_exit_1_on_a_split(monkeypatch, tmp_path):
    _patch(monkeypatch, Fake([page([node("postgres", "shop.public.orders"), node("postgres", "public.orders")])]))
    res, out = _audit(tmp_path)
    assert res.exit_code == 1
    assert json.loads(out.read_text())["split_groups"]


def test_cli_refuses_an_existing_out_file(monkeypatch, tmp_path):
    _patch(monkeypatch, Fake([page([])]))
    out = tmp_path / "r.json"
    out.write_text("keep")
    res, _ = _audit(tmp_path)
    assert res.exit_code == 2 and str(out) in res.output and out.read_text() == "keep"


def test_cli_exit_2_on_a_transport_error_and_no_file(monkeypatch, tmp_path):
    def boom(url, body, headers):
        raise OSError("down")
    _patch(monkeypatch, boom)
    res, out = _audit(tmp_path)
    assert res.exit_code == 2 and not out.exists()


def test_cli_exit_2_when_token_env_is_unset(monkeypatch, tmp_path):
    monkeypatch.delenv("DH_TOKEN_NOPE", raising=False)
    res, _ = _audit(tmp_path, "--token-env", "DH_TOKEN_NOPE")
    assert res.exit_code == 2 and "DH_TOKEN_NOPE" in res.output


@pytest.mark.parametrize("args", [["--page-size", "0"], ["--page-size", "501"], ["--max-rps", "0"]])
def test_cli_refuses_bad_limits(monkeypatch, tmp_path, args):
    _patch(monkeypatch, Fake([page([])]))
    res, out = _audit(tmp_path, *args)
    assert res.exit_code == 2 and not out.exists()


def test_the_token_appears_nowhere(monkeypatch, tmp_path):
    tok = "tok-Zq7vX-distinctive"
    monkeypatch.setenv("DH_T", tok)
    runner = CliRunner(mix_stderr=False) if "mix_stderr" in CliRunner.__init__.__code__.co_varnames else CliRunner()

    def everything(res, out):
        text = (res.stdout or "") + (getattr(res, "stderr", "") or "")
        return text + (out.read_text() if out.exists() else "")

    seen: List[str] = []

    def spy(url, body, headers):
        seen.append(headers.get("Authorization", ""))
        return {"data": {"scrollAcrossEntities": {"nextScrollId": None, "searchResults": []}}}

    _patch(monkeypatch, spy)
    out = tmp_path / "ok.json"
    res = runner.invoke(app, ["datahub", "audit-urns", "--server", SERVER, "--out", str(out), "--token-env", "DH_T"])
    assert res.exit_code == 0 and seen == [f"Bearer {tok}"]
    assert tok not in everything(res, out)

    def leaky(url, body, headers):
        return {"errors": [{"message": f"bad credential {tok}"}]}

    _patch(monkeypatch, leaky)
    out2 = tmp_path / "err.json"
    res = runner.invoke(app, ["datahub", "audit-urns", "--server", SERVER, "--out", str(out2), "--token-env", "DH_T"])
    assert res.exit_code == 2 and tok not in everything(res, out2)


def test_help_is_reachable_from_the_main_app():
    for cmd in ("audit-urns", "compare-urns"):
        res = CliRunner().invoke(app, ["datahub", cmd, "--help"])
        assert res.exit_code == 0
    assert "--token" not in CliRunner().invoke(app, ["datahub", "audit-urns", "--help"]).output.replace("--token-env", "")


# ---- compare -------------------------------------------------------------

def _ds(platform: str, name: str, env: str = "PROD", key: str = "") -> Dict[str, Any]:
    from dag_tools.datahub_audit.normalize import normalized_name
    return {"urn": urn(platform, name, env), "platform": platform, "name": name, "env": env,
            "instance": None, "key": normalized_name(platform, name, None), "described": True, "removed": False}


def _rep(label: str, datasets: List[Dict[str, Any]], edges: List[List[str]]) -> Dict[str, Any]:
    return {"schema_version": 1, "label": label, "datasets": datasets, "edges": edges}


def _cmp(tmp_path, left, right):
    lp, rp, out = tmp_path / "l.json", tmp_path / "r.json", tmp_path / "c.json"
    lp.write_text(json.dumps(left))
    rp.write_text(json.dumps(right))
    res = CliRunner().invoke(app, ["datahub", "compare-urns", str(lp), str(rp), "--out", str(out)])
    return res, (json.loads(out.read_text()) if out.exists() else None)


def test_compare_identical_reports_exit_0(tmp_path):
    r = _rep("a", [_ds("postgres", "shop.public.orders")], [])
    res, out = _cmp(tmp_path, r, dict(r, label="b"))
    assert res.exit_code == 0 and out["tables"][0]["status"] == "same_urns"
    _assert_owner_only(tmp_path / "c.json")


def test_compare_prod_and_dev_are_different_urns_differing_in_env(tmp_path):
    left = _rep("prod", [_ds("postgres", "shop.public.orders", "PROD")], [])
    right = _rep("dev", [_ds("postgres", "shop.public.orders", "DEV")], [])
    res, out = _cmp(tmp_path, left, right)
    assert res.exit_code == 1
    (t,) = out["tables"]
    assert t["status"] == "different_urns" and t["differs_in"] == ["env"]
    assert out["left_label"] == "prod" and out["right_label"] == "dev"


def test_compare_a_table_on_one_side_only(tmp_path):
    left = _rep("a", [_ds("postgres", "shop.public.orders"), _ds("postgres", "shop.public.customers")], [])
    right = _rep("b", [_ds("postgres", "shop.public.orders")], [])
    res, out = _cmp(tmp_path, left, right)
    assert res.exit_code == 1
    assert {t["key"]: t["status"] for t in out["tables"]} == {
        "public.orders": "same_urns", "public.customers": "only_left"}


def test_compare_an_edge_on_one_side_only_uses_logical_endpoints(tmp_path):
    a, b = _ds("postgres", "shop.public.orders"), _ds("clickhouse", "shop.orders")
    ghost = urn("postgres", "shop.public.ghost")
    left = _rep("a", [a, b], [[a["urn"], b["urn"]]])
    right = _rep("b", [a, b], [[ghost, b["urn"]]])
    res, out = _cmp(tmp_path, left, right)
    assert res.exit_code == 1
    (el,), (er,) = out["edges_only_left"], out["edges_only_right"]
    assert el["upstream"] == {"platform": "postgres", "key": "public.orders"}
    assert er["upstream"] == {"platform": "postgres", "key": "public.ghost"}
    assert er["upstream_urns"]["right"] == [ghost] and er["upstream_urns"]["left"] == []


def test_compare_exit_2_cases(tmp_path):
    good = _rep("a", [], [])
    bad = dict(good, schema_version=2)
    res, _ = _cmp(tmp_path, good, bad)
    assert res.exit_code == 2
    res = CliRunner().invoke(app, ["datahub", "compare-urns", str(tmp_path / "nope"), str(tmp_path / "nope2"),
                                   "--out", str(tmp_path / "x.json")])
    assert res.exit_code == 2
    (tmp_path / "l.json").write_text(json.dumps(good))
    existing = tmp_path / "c.json"
    existing.write_text("keep")
    res = CliRunner().invoke(app, ["datahub", "compare-urns", str(tmp_path / "l.json"), str(tmp_path / "l.json"),
                                   "--out", str(existing)])
    assert res.exit_code == 2 and str(existing) in res.output


# --- the reader talks to the named GMS and nowhere else -----------------------


@pytest.mark.parametrize("server", ["file:///etc", "ftp://gms.invalid", "gms.invalid:8080"])
def test_the_reader_refuses_an_address_that_is_not_http(server):
    with pytest.raises(ValueError, match="http:// or https://"):
        GraphQLReader(server, None, transport=lambda *a: {"data": {}})


def test_a_redirect_is_refused_and_the_token_never_reaches_its_target():
    import http.server
    import threading

    hits: List[Dict[str, str]] = []

    class Target(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            hits.append(dict(self.headers))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"data": {}}')

        do_POST = do_GET  # noqa: N815

        def log_message(self, *args):
            pass

    target = http.server.HTTPServer(("127.0.0.1", 0), Target)
    target_url = f"http://127.0.0.1:{target.server_port}/elsewhere"

    class Redirector(http.server.BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            self.send_response(307)
            self.send_header("Location", target_url)
            self.end_headers()

        def log_message(self, *args):
            pass

    redirector = http.server.HTTPServer(("127.0.0.1", 0), Redirector)
    for srv in (target, redirector):
        threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        reader = GraphQLReader(
            f"http://127.0.0.1:{redirector.server_port}", "tok-redirect-canary",
            transport=client_mod.default_transport_factory(5),
        )
        with pytest.raises(ReadError, match="redirected") as info:
            reader.read(queries.GET_DATASET, {"urn": "urn:li:dataset:x"})
        assert "tok-redirect-canary" not in str(info.value)
        assert hits == []
    finally:
        for srv in (target, redirector):
            srv.shutdown()
            srv.server_close()


# ---- truncated lineage and paging that does not advance (gov READ at c7c47a96) ----


def test_lineage_at_exactly_the_cap_is_not_truncated():
    n = node("postgres", "shop.public.orders", upstream=[urn("postgres", "shop.public.x")], total=1)
    res = read_catalog(GraphQLReader(SERVER, None, transport=Fake([page([n])], {})), edge_count=1)
    assert res.warnings == []


def test_cli_truncated_lineage_exits_1_and_counts_the_warning(monkeypatch, tmp_path):
    up = node("postgres", "shop.public.x")
    n = node("postgres", "shop.public.orders", upstream=[up["urn"]], total=5)
    fake = Fake([page([n])], {up["urn"]: up})
    _patch(monkeypatch, fake)
    res, out = _audit(tmp_path, "--edge-count", "1")
    assert res.exit_code == 1, res.output
    assert ("split_groups=0 dead_end_edges=0 warnings=1 lineage_cut_short=1 "
            "upstream_edges_skipped=4") in res.output
    assert "orders" not in res.output.replace(str(out), "")
    assert fake.calls[0]["req"]["variables"]["edgeCount"] == 1
    rep = json.loads(out.read_text())
    assert rep["counts"]["warnings"] == 1 and rep["counts"]["upstream_edges_skipped"] == 4
    assert rep["truncated_lineage"] == [{"urn": n["urn"], "upstream_total": 5, "read": 1}]


def test_cli_clean_line_says_no_warnings(monkeypatch, tmp_path):
    _patch(monkeypatch, Fake([page([node("postgres", "shop.public.orders")])]))
    res, _ = _audit(tmp_path)
    assert res.exit_code == 0 and "warnings=0 lineage_cut_short=0 upstream_edges_skipped=0" in res.output


def test_a_scroll_id_handed_back_twice_stops_paging():
    pages = [page([node("postgres", "a.b.one")], "s1"), page([node("postgres", "a.b.two")], "s1")]
    with pytest.raises(ReadError, match="scroll id already used"):
        read_catalog(GraphQLReader(SERVER, None, transport=Fake(pages)), page_size=1)


def test_a_page_with_nothing_new_that_names_a_next_page_stops_paging():
    one = node("postgres", "a.b.one")
    pages = [page([one], "s1"), page([one], "s2")]
    with pytest.raises(ReadError, match="added no new dataset"):
        read_catalog(GraphQLReader(SERVER, None, transport=Fake(pages)), page_size=1)


def test_cli_paging_that_does_not_advance_exits_2_and_writes_nothing(monkeypatch, tmp_path):
    pages = [page([node("postgres", "a.b.one")], "s1"), page([node("postgres", "a.b.two")], "s1")]
    _patch(monkeypatch, Fake(pages))
    res, out = _audit(tmp_path, "--page-size", "1")
    assert res.exit_code == 2 and not out.exists()


def _pages(count: int) -> List[Dict[str, Any]]:
    return [page([node("postgres", f"a.b.t{i}")], f"s{i}" if i < count - 1 else None)
            for i in range(count)]


def test_the_page_limit_stops_with_more_to_read():
    with pytest.raises(ReadError, match="page limit .*--max-pages"):
        read_catalog(GraphQLReader(SERVER, None, transport=Fake(_pages(3))), page_size=1, max_pages=2)


def test_a_catalog_that_ends_at_the_page_limit_is_read_whole():
    res = read_catalog(GraphQLReader(SERVER, None, transport=Fake(_pages(2))), page_size=1, max_pages=2)
    assert len(res.records) == 2


def test_cli_page_limit_exits_2_with_a_clear_error_and_writes_nothing(monkeypatch, tmp_path):
    _patch(monkeypatch, Fake(_pages(3)))
    res, out = _audit(tmp_path, "--page-size", "1", "--max-pages", "1")
    assert res.exit_code == 2 and not out.exists()
    assert "--max-pages" in res.output and "--platform or --domain" in res.output


JOB = "urn:li:dataJob:(urn:li:dataFlow:(dagster,harbor_flow,PROD),harbor_job)"


def _with_job_upstream(n: Dict[str, Any]) -> Dict[str, Any]:
    """A dataset's upstream lineage also lists the job that writes it."""
    n["upstream"]["relationships"].append({"entity": {"urn": JOB, "type": "DATA_JOB"}})
    n["upstream"]["total"] += 1
    return n


def test_a_job_upstream_is_counted_not_fetched_and_not_an_edge():
    up = node("postgres", "shop.public.x")
    n = _with_job_upstream(node("postgres", "shop.public.orders", upstream=[up["urn"]]))
    fake = Fake([page([n, up])])
    res = read_catalog(GraphQLReader(SERVER, None, transport=fake))
    assert res.edges == [(up["urn"], n["urn"])]
    assert res.non_dataset_upstreams == 1
    assert not [c for c in fake.calls if c["req"]["query"] == queries.GET_DATASET]
    report = audit(res.records, res.edges, res.extra_records, res.warnings,
                   res.truncated_lineage, res.non_dataset_upstreams)
    assert report.counts()["non_dataset_upstreams"] == 1
    assert report.dead_end_edges == [] and report.is_clean


def test_cli_line_counts_job_upstreams(monkeypatch, tmp_path):
    _patch(monkeypatch, Fake([page([_with_job_upstream(node("postgres", "shop.public.orders"))])]))
    res, out = _audit(tmp_path)
    assert res.exit_code == 0, res.output
    assert "non_dataset_upstreams=1" in res.output
    assert json.loads(out.read_text())["counts"]["non_dataset_upstreams"] == 1


# ---- gov review asks: absent endpoints, stubs, removed, scope backstop, normalize, exits ----


def _with_absent(ghost_urn: str, nodes: List[Dict[str, Any]]) -> Fake:
    """A server that answers `dataset(urn:)` with null for the ghost."""
    return Fake([page(nodes)], {ghost_urn: None})


def test_an_absent_endpoint_is_not_a_dataset_a_split_member_or_a_live_edge():
    ghost = urn("postgres", "shop.public.orders")
    twin = node("postgres", "public.orders")
    down = node("postgres", "shop.public.report", upstream=[ghost])
    fake = _with_absent(ghost, [twin, down])
    res = read_catalog(GraphQLReader(SERVER, None, transport=fake))
    assert [c["req"]["variables"]["urn"] for c in fake.calls
            if c["req"]["query"] == queries.GET_DATASET] == [ghost]
    r = audit(res.records, res.edges, res.extra_records, res.warnings)
    assert ghost not in [d["urn"] for d in r.datasets]
    assert sorted(d["urn"] for d in r.datasets) == sorted([twin["urn"], down["urn"]])
    assert r.split_groups == []
    (d,) = r.dead_end_edges
    assert d["upstream"] == ghost and d["stub"] == "upstream" and d["group_urns"] == [twin["urn"]]


def test_a_described_upstream_with_an_undescribed_downstream_is_a_downstream_stub():
    up = node("postgres", "shop.public.orders")
    down = node("postgres", "shop.public.report", described=False, upstream=[up["urn"]])
    (d,) = run([up, down]).dead_end_edges
    assert d["stub"] == "downstream" and d["downstream"] == down["urn"]


def test_a_downstream_that_is_absent_is_a_downstream_stub():
    ghost = urn("postgres", "shop.public.report")
    from dag_tools.datahub_audit.audit import DatasetRecord
    up = node("postgres", "shop.public.orders")
    absent = DatasetRecord(ghost, "postgres", "shop.public.report", "PROD", None, present=False)
    present_up = DatasetRecord(up["urn"], "postgres", "shop.public.orders", "PROD", None, described=True)
    r = audit([present_up], [(up["urn"], ghost)], [absent])
    (d,) = r.dead_end_edges
    assert d["stub"] == "downstream"
    assert ghost not in [x["urn"] for x in r.datasets]


def test_schema_metadata_without_properties_counts_as_described():
    a = node("postgres", "shop.public.orders", described=False)
    a["schemaMetadata"] = {"name": "orders"}
    b = node("postgres", "shop.public.report", upstream=[a["urn"]])
    r = run([a, b])
    assert r.dead_end_edges == []
    assert {d["urn"]: d["described"] for d in r.datasets}[a["urn"]] is True


def test_a_removed_dataset_is_reported_removed():
    gone = node("postgres", "shop.public.orders")
    gone["status"] = {"removed": True}
    live = node("postgres", "shop.public.customers")
    r = run([gone, live])
    assert {d["urn"]: d["removed"] for d in r.datasets} == {gone["urn"]: True, live["urn"]: False}


def test_a_hit_from_another_platform_is_counted_out_of_scope_and_its_lineage_not_read():
    stray_up = urn("clickhouse", "shop.crates")
    stray = node("clickhouse", "shop.berths", upstream=[stray_up])
    mine = node("postgres", "shop.public.harbor")
    fake = Fake([page([mine, stray])], {})
    res = read_catalog(GraphQLReader(SERVER, None, transport=fake), platforms={"postgres"})
    assert [r.urn for r in res.records] == [mine["urn"]]
    assert res.edges == []
    assert not [c for c in fake.calls if c["req"]["query"] == queries.GET_DATASET]
    r = audit(res.records, res.edges, res.extra_records, res.warnings)
    assert r.out_of_scope_endpoints == 1 and r.datasets_read == 1 and r.dead_end_edges == []


def test_cli_platform_flag_backstop_drops_a_stray_hit(monkeypatch, tmp_path):
    stray = node("clickhouse", "shop.berths", upstream=[urn("clickhouse", "shop.crates")])
    mine = node("postgres", "shop.public.harbor")
    fake = Fake([page([mine, stray])], {})
    _patch(monkeypatch, fake)
    res, out = _audit(tmp_path, "--platform", "postgres")
    assert res.exit_code == 0, res.output
    assert json.loads(out.read_text())["counts"]["out_of_scope_endpoints"] == 1
    assert not [c for c in fake.calls if c["req"]["query"] == queries.GET_DATASET]


def test_a_slash_instance_prefix_is_stripped_so_a_path_name_groups_with_its_twin():
    r = run([node("s3", "inst1/sales/orders", instance="inst1"), node("s3", "sales/orders")])
    (g,) = group(r, "s3")
    assert g["differs_in"] == ["instance"] and len(g["urns"]) == 2


def test_dbt_drops_its_database_like_the_other_three_part_platforms():
    r = run([node("dbt", "shop.public.orders"), node("dbt", "crm.public.orders")])
    (g,) = group(r, "dbt")
    assert g["differs_in"] == ["database"] and len(g["urns"]) == 2


def test_names_that_differ_beyond_the_database_are_other_not_database():
    from dag_tools.datahub_audit.audit import DatasetRecord
    from dag_tools.datahub_audit.normalize import differences
    a = DatasetRecord(urn("postgres", "shop.public.orders"), "postgres", "shop.public.orders", "PROD", None)
    b = DatasetRecord(urn("postgres", "crm.public.orders_v2"), "postgres", "crm.public.orders_v2", "PROD", None)
    assert differences([a, b]) == ["other"]


@pytest.mark.parametrize("side", ["left", "right"])
def test_compare_reports_that_differ_only_in_edges_exit_1(tmp_path, side):
    a, b = _ds("postgres", "shop.public.orders"), _ds("clickhouse", "shop.orders")
    with_edge = _rep("a", [a, b], [[a["urn"], b["urn"]]])
    without = _rep("b", [a, b], [])
    left, right = (with_edge, without) if side == "left" else (without, with_edge)
    res, out = _cmp(tmp_path, left, right)
    assert res.exit_code == 1, res.output
    assert {t["status"] for t in out["tables"]} == {"same_urns"}
    assert len(out[f"edges_only_{side}"]) == 1


def test_cli_a_server_address_that_is_not_http_exits_2_with_no_file(tmp_path):
    out = tmp_path / "r.json"
    res = CliRunner().invoke(app, ["datahub", "audit-urns", "--server", "ftp://gms.invalid", "--out", str(out)])
    assert res.exit_code == 2 and not out.exists()
    assert not isinstance(res.exception, ValueError)


def test_compare_a_report_with_the_right_version_and_a_missing_key_exits_2(tmp_path):
    good = _rep("a", [], [])
    broken = _rep("b", [{"urn": urn("postgres", "shop.public.orders")}], [])
    res, out = _cmp(tmp_path, good, broken)
    assert res.exit_code == 2 and out is None
    assert not isinstance(res.exception, KeyError)


def test_a_response_with_null_data_and_no_errors_is_a_read_error():
    reader = GraphQLReader(SERVER, None, transport=lambda *a: {"data": None})
    with pytest.raises(ReadError):
        reader.read(queries.SCROLL_DATASETS, {})


def test_cli_a_null_data_response_exits_2_and_writes_nothing(monkeypatch, tmp_path):
    _patch(monkeypatch, lambda url, body, headers: {"data": None})
    res, out = _audit(tmp_path)
    assert res.exit_code == 2 and not out.exists()
    assert not isinstance(res.exception, (AttributeError, TypeError))


def test_cli_an_existing_out_file_is_refused_before_the_catalog_is_read(monkeypatch, tmp_path):
    fake = Fake([page([node("postgres", "shop.public.orders")])])
    _patch(monkeypatch, fake)
    out = tmp_path / "r.json"
    out.write_text("keep")
    res, _ = _audit(tmp_path)
    assert res.exit_code == 2 and fake.calls == [] and out.read_text() == "keep"
