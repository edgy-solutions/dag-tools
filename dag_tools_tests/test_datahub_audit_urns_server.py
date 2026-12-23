"""audit-urns against a real, throwaway DataHub (oldest and current in CI).

Skips unless DAGTOOLS_E2E_DATAHUB_AUDIT=1. The GMS must be on loopback.
Bring one up as .github/workflows/datahub-servers.yml does: DataHub's quickstart
compose at the tag, plus the matching override in dag_tools_tests/datahub_server/.
"""
from __future__ import annotations

import ipaddress
import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple
from urllib.parse import urlparse

import pytest
from typer.testing import CliRunner

from dag_tools.datahub_audit import queries
from dag_tools.datahub_audit.audit import read_catalog
from dag_tools.datahub_audit.client import GraphQLReader
from dag_tools.qual.cli import app

pytestmark = pytest.mark.skipif(
    os.environ.get("DAGTOOLS_E2E_DATAHUB_AUDIT") != "1",
    reason="set DAGTOOLS_E2E_DATAHUB_AUDIT=1 with a throwaway DataHub on loopback",
)

GMS = os.environ.get("DAGTOOLS_E2E_DATAHUB_AUDIT_GMS", "http://127.0.0.1:8080")
DOMAIN = "urn:li:domain:sales"


def _urn(platform: str, name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},PROD)"


PG_A, PG_B = _urn("postgres", "shop.public.Orders"), _urn("postgres", "public.orders")
CH, CH_EVENTS = _urn("clickhouse", "shop.orders"), _urn("clickhouse", "shop.events")
GHOST, CUSTOMERS = _urn("postgres", "shop.public.ghost"), _urn("postgres", "crm.public.customers")
# A job writing PG_B: DataHub lists it among PG_B's upstreams, and it is not a dataset.
JOB = "urn:li:dataJob:(urn:li:dataFlow:(airflow,shop_flow,PROD),copy_orders)"


def _require_loopback(address: str) -> None:
    host = urlparse(address).hostname or ""
    try:
        ok = ipaddress.ip_address(host).is_loopback
    except ValueError:
        ok = host == "localhost"
    if not ok:
        pytest.fail(f"refusing to run: {address} is not a loopback address", pytrace=False)


def _read() -> Tuple[int, int, int]:
    res = read_catalog(GraphQLReader(GMS, None, max_rps=20.0))
    return len(res.records), len(res.edges), res.non_dataset_upstreams


@pytest.fixture(scope="module")
def seeded() -> None:
    _require_loopback(GMS)
    from datahub.emitter.mcp import MetadataChangeProposalWrapper
    from datahub.emitter.rest_emitter import DatahubRestEmitter
    from datahub.metadata.schema_classes import (
        DataJobInputOutputClass, DatasetPropertiesClass, DomainPropertiesClass, DomainsClass,
        StatusClass, UpstreamClass, UpstreamLineageClass, DatasetLineageTypeClass,
    )

    em = DatahubRestEmitter(GMS)

    def emit(urn: str, aspect: Any) -> None:
        em.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=aspect))

    for u in (PG_A, PG_B, CH, CH_EVENTS, CUSTOMERS):
        emit(u, DatasetPropertiesClass(name=u.split(",")[1]))
    emit(GHOST, StatusClass(removed=False))  # exists, never described
    emit(DOMAIN, DomainPropertiesClass(name="sales"))
    emit(CUSTOMERS, DomainsClass(domains=[DOMAIN]))
    up = lambda u: UpstreamClass(dataset=u, type=DatasetLineageTypeClass.TRANSFORMED)  # noqa: E731
    emit(CH, UpstreamLineageClass(upstreams=[up(PG_A)]))
    emit(CH_EVENTS, UpstreamLineageClass(upstreams=[up(GHOST)]))
    emit(JOB, DataJobInputOutputClass(inputDatasets=[PG_A], outputDatasets=[PG_B]))

    deadline, last = time.time() + 120, None
    while time.time() < deadline:
        counts = _read()
        if counts == last and counts[0] >= 6 and counts[1] >= 2 and counts[2] >= 1:
            return
        last = counts
        time.sleep(5)
    pytest.fail("waiting for indexing: wanted >=6 datasets, >=2 edges and >=1 job upstream stable, "
                f"last saw {last}")


def _run(tmp_path: Path, *extra: str) -> Tuple[int, Dict[str, Any]]:
    out = tmp_path / f"r{len(list(tmp_path.iterdir()))}.json"
    res = CliRunner().invoke(app, ["datahub", "audit-urns", "--server", GMS, "--out", str(out),
                                   "--max-rps", "20", *extra])
    return res.exit_code, json.loads(out.read_text()) if out.exists() else {}


def test_every_read_query_runs_without_graphql_errors(seeded):
    reader = GraphQLReader(GMS, None, max_rps=20.0)
    reader.read(queries.SCROLL_DATASETS, {"count": 5, "scrollId": None, "edgeCount": 10, "orFilters": None})
    reader.read(queries.GET_DATASET, {"urn": PG_A})
    assert len(queries.READ_QUERIES) == 2


def test_the_report_has_the_twin_group_the_dead_end_and_the_edge(seeded, tmp_path):
    code, rep = _run(tmp_path)
    assert code == 1
    twin = [g for g in rep["split_groups"] if g["platform"] == "postgres" and g["key"] == "public.orders"]
    assert twin and twin[0]["differs_in"] == ["case", "database"]
    assert any(d["upstream"] == GHOST for d in rep["dead_end_edges"])
    assert [PG_A, CH] in rep["edges"]
    # The job upstream is counted, not read as a dataset (which the server cannot answer).
    assert rep["counts"]["non_dataset_upstreams"] >= 1
    assert not any(JOB in pair for pair in rep["edges"])


def test_platform_and_domain_scope_the_read(seeded, tmp_path):
    _, ch = _run(tmp_path, "--platform", "clickhouse")
    assert {d["platform"] for d in ch["datasets"] if d["urn"] in (CH, CH_EVENTS)} == {"clickhouse"}
    assert ch["counts"]["datasets_read"] == 2 and ch["scope"]["platforms"] == ["clickhouse"]
    _, dom = _run(tmp_path, "--domain", DOMAIN)
    assert dom["counts"]["datasets_read"] == 1


def test_compare_of_a_report_with_itself_exits_0(seeded, tmp_path):
    _, rep = _run(tmp_path)
    path = next(tmp_path.iterdir())
    res = CliRunner().invoke(app, ["datahub", "compare-urns", str(path), str(path),
                                   "--out", str(tmp_path / "cmp.json")])
    assert res.exit_code == 0, res.output
