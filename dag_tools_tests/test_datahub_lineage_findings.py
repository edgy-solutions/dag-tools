"""Four lineage findings, read from the DataHub characterization recordings.

Each test states what a reader of the lineage would expect to find in the catalog,
and is marked as an expected failure because today's recordings show something
else. The recordings (``datahub_characterization/recorded/<job>.<server>.json``)
are what dag-tools published on a real DataHub, read back; see
``docs/agents/datahub-characterization.md``. These tests change nothing and judge
nothing about which fix is right. They are strict, so when a recording stops
showing the finding the test fails as an unexpected pass, and the mark comes off
with the ruled fix. The plain-words summary is ``docs/datahub-lineage-findings.md``.

Only an ``AssertionError`` counts as the expected failure. A recording that is
missing or cannot be read fails the test outright.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Iterator, List, Tuple

import pytest

RECORDED = Path(__file__).parent / "datahub_characterization" / "recorded"

# Platforms that are not where a table is stored: dagster's own datasets, and dbt's,
# which DataHub keeps beside the warehouse table as a sibling.
NOT_PHYSICAL = {"dagster", "dbt"}

# The first name segment a writer puts in front of a dagster-platform dataset's name.
WRITER_PREFIXES = {"dbt", "dlt"}

URN_HEAD = "urn:li:dataset:(urn:li:dataPlatform:"


def _recordings(*jobs: str) -> Iterator[Tuple[str, Dict[str, Any]]]:
    """``(label, dagtools record)`` for each server's recording of each job."""
    found = 0
    for job in jobs:
        for path in sorted(RECORDED.glob(f"{job}.*.json")):
            found += 1
            yield path.stem, json.loads(path.read_text())["dagtools"]
    if found < 2 * len(jobs):
        pytest.fail(f"expected a recording per server for {jobs}, found {found} in {RECORDED}")


def _split(urn: str) -> Tuple[str, str]:
    """``(platform, name)`` of a dataset URN."""
    if not urn.startswith(URN_HEAD):
        pytest.fail(f"not a dataset URN: {urn}")
    platform, rest = urn[len(URN_HEAD):].split(",", 1)
    return platform, rest.rsplit(",", 1)[0]


def _short(urn: str) -> str:
    platform, name = _split(urn)
    return f"{platform} {name}"


def _table(name: str) -> str:
    """The last two dotted segments: schema (or database) and table."""
    return ".".join(name.split(".")[-2:])


SOURCE_JOBS = ("postgres", "mssql", "s3", "superset")


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        "Published today: a dbt model is a dagster dataset (dbt.<schema>.<model>) and also a ClickHouse one "
        "(<schema>.<model>); a mixed-case dlt table is a dagster stub (dlt.<db>.<table>) beside its ClickHouse "
        "table. A reader expects one dataset per asset, on the platform that stores it."
    ),
)
def test_each_asset_is_one_dataset_not_a_dagster_twin_beside_a_physical_one() -> None:
    """Finding 1: an asset published twice, once on its physical platform and once on dagster.

    Today, in the postgres, mssql, s3 and superset jobs on both servers, each dbt model
    is in the catalog as a described dagster dataset from the lineage sensor and as a
    ClickHouse dataset from dbt's own ingest, and the mixed-case dlt table is a dagster
    stub beside ClickHouse datasets for the same table. A reader of the lineage expects
    one dataset per asset, so no dagster dataset names a table that is also in the
    catalog on a physical platform.
    """
    twins: List[str] = []
    for label, rec in _recordings(*SOURCE_JOBS):
        physical = {}
        for ds in rec["datasets"]:
            platform, name = _split(ds["urn"])
            if platform not in NOT_PHYSICAL:
                physical.setdefault(name.lower(), []).append(platform)
        for ds in rec["datasets"]:
            platform, name = _split(ds["urn"])
            if platform != "dagster":
                continue
            segments = name.split(".")
            bare = ".".join(segments[1:]) if segments[0] in WRITER_PREFIXES else name
            for other in physical.get(bare.lower(), []):
                twins.append(f"{label}: dagster {name} beside {other} {bare}")
    assert twins == [], "assets published twice:\n" + "\n".join(twins)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        "Published today: the lineage sensor names every dbt model and seed only on the dagster platform "
        "(dbt.<schema>.<model>). A reader expects the sensor to name the ClickHouse table dbt built, "
        "clickhouse <schema>.<model>, as dbt's own ingest names it."
    ),
)
def test_the_sensor_gives_each_dbt_model_its_physical_urn() -> None:
    """Finding 2: dbt models get no physical URN from the sensor.

    The dbt job runs dbt with no ingest of its own, so everything in its recording is
    what the lineage sensor published. Today the sensor names each dbt model and seed
    as ``dagster,dbt.<schema>.<model>`` and names no ClickHouse table for it, in the
    dbt job and in every job that runs dbt. A reader of the lineage expects the sensor
    to name the table dbt built, ``clickhouse,<schema>.<model>``, which is also the
    name dbt's own ingest gives it in the other jobs.
    """
    missing: List[str] = []
    for label, rec in _recordings("dbt", *SOURCE_JOBS):
        emitted = set(rec["sensor_emitted_datasets"])
        for key in rec["dagster_assets"]:
            parts = key.split("/")
            if parts[0] != "dbt":
                continue
            expected = f"{URN_HEAD}clickhouse,{'.'.join(parts[1:]).lower()},PROD)"
            if expected not in emitted:
                on = sorted(_short(u) for u in emitted if _split(u)[1].lower().endswith(".".join(parts[1:]).lower()))
                missing.append(f"{label}: {key} -> no {_short(expected)}; sensor named {on}")
    assert missing == [], "dbt assets with no physical URN from the sensor:\n" + "\n".join(missing)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        "Published today: dlt writes a mixed-case source table as landing___dock_shifts (yard___gate_logs), "
        "the sensor names the ClickHouse table landing___dockshifts (yard___gatelogs), and the dbt model's "
        "edge ends at a stub with the other spelling. A reader expects the edge to reach the described table."
    ),
)
def test_a_cross_writer_edge_does_not_dead_end_on_spelling() -> None:
    """Finding 3: an edge between two writers that dead-ends on spelling.

    Today the mixed-case source table (``DockShifts``; ``GateLogs`` in the mssql job)
    is written by dlt as ``landing___dock_shifts``, with an underscore between the
    words, and named by the sensor as ClickHouse ``landing___dockshifts``, with none.
    The dbt model that reads it gets its upstream edge from the ``dock_shifts``
    spelling, so the edge ends at a stub, while the described ClickHouse table, the
    one with lineage back to the source, is spelled the other way. A reader of the
    lineage expects no edge to end at a stub whose name differs from a described
    dataset's only by an underscore.
    """
    dead: List[str] = []
    for label, rec in _recordings(*SOURCE_JOBS):
        described = [ds["urn"] for ds in rec["datasets"] if ds["described"]]
        for edge in rec["dead_end_edges"]:
            ends = {"upstream": [edge["upstream"]], "downstream": [edge["downstream"]]}
            ends["both"] = ends["upstream"] + ends["downstream"]
            for stub in ends[edge["stub"]]:
                table = _table(_split(stub)[1]).lower()
                for urn in described:
                    other = _table(_split(urn)[1]).lower()
                    if other != table and other.replace("_", "") == table.replace("_", ""):
                        dead.append(
                            f"{label}: {_short(edge['upstream'])} -> {_short(edge['downstream'])} "
                            f"ends at stub {_short(stub)}; described {_short(urn)}"
                        )
    assert dead == [], "edges that dead-end on spelling:\n" + "\n".join(dead)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        "Published today: the SQL IO manager's ClickHouse assets are on the dagster platform only "
        "(dagster char_wh.yard_tallies), and no ClickHouse dataset is named. A reader expects the table the "
        "IO manager wrote, clickhouse char_wh.yard_tallies, as DataHub's ClickHouse ingest names it."
    ),
)
def test_the_sql_io_manager_publishes_a_clickhouse_asset_on_clickhouse() -> None:
    """Finding 4: the SQL IO manager publishes ClickHouse assets on the dagster platform only.

    In the clickhouse job two assets are written to ClickHouse through
    ``ConfigurableSQLIOManager``. Today the sensor names both on the dagster platform
    only, because the IO manager reports no platform for a ``clickhousedb`` target, so
    nothing ties them to the ClickHouse tables DataHub's ClickHouse ingest finds. A
    reader of the lineage expects the table the IO manager wrote, named as that ingest
    names it (``clickhouse,char_wh.yard_tallies``), and no dagster-only dataset for it.
    """
    problems: List[str] = []
    for label, rec in _recordings("clickhouse"):
        emitted = set(rec["sensor_emitted_datasets"])
        expected = f"{URN_HEAD}clickhouse,char_wh.yard_tallies,PROD)"
        if expected not in emitted:
            problems.append(f"{label}: no {_short(expected)}")
        for urn in sorted(emitted):
            if _split(urn)[0] == "dagster":
                problems.append(f"{label}: {_short(urn)} on the dagster platform only")
    assert problems == [], "ClickHouse assets not on ClickHouse:\n" + "\n".join(problems)
