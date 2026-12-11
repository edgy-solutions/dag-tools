"""``lineage.columns``: columns derived from the bundle's name or key (synthetic vocabulary only)."""
import copy
import logging
from pathlib import Path
from typing import Any, Dict, Optional, Tuple
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

pytest.importorskip("lxml")
pytest.importorskip("pyarrow")
lance = pytest.importorskip("lance")

from dag_tools.components.document_tables.component import _table_metadata  # noqa: E402
from dag_tools.documents.engine import (  # noqa: E402
    BundleStats,
    compile_mapping,
    empty_tables,
    lineage_values_for,
    run_bundle,
)
from dag_tools.documents.lance_writer import LanceWriter, SchemaMismatch  # noqa: E402
from dag_tools.documents.mapping import REJECTS_TABLE, SYSTEM_COLUMNS, MappingError, load_mapping  # noqa: E402
from dag_tools_tests.documents_synthetic import MAPPING, bundle_files, manifest_xml, write_tree  # noqa: E402
from dag_tools_tests.test_documents_engine import Collect, mem_bundle  # noqa: E402

INGESTED = datetime(2026, 4, 1, 12, 0, 0, tzinfo=timezone.utc)
KEY = "north/lane7/north-b_2026-03"
COLUMNS = {
    "depot_site": {"from": "bundle_name", "regex": r"^(?P<value>[a-z]+)-"},
    "route": {"from": "bundle_key", "regex": r"/lane(?P<value>\d+)/", "type": "int32"},
}


def mapping_with(columns: Optional[Dict[str, Any]] = None, base: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    m = copy.deepcopy(base or MAPPING)
    if columns is not None:
        m["lineage"]["columns"] = copy.deepcopy(columns)
    return m


def small(columns: Optional[Dict[str, Any]] = None, tables: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    m = {
        "version": 1,
        "document": {"match": ["*.xml"], "max_bytes": 10_000},
        "tables": tables or {
            "t": {"rows": "/a/item", "columns": {"v": "@v"}},
            "loose": {"members": ["*.bin"], "columns": {"path": {"member": "path"}}},
        },
    }
    if columns is not None:
        m["lineage"] = {"columns": copy.deepcopy(columns)}
    return m


def run(mapping: Dict[str, Any], files: Dict[str, bytes], key: str = KEY) -> Tuple[Any, Any, Any]:
    cm = compile_mapping(load_mapping(mapping))
    sink = Collect()
    stats = run_bundle(cm, mem_bundle(files, key=key), sink, ingested_at=INGESTED)
    return cm, stats, sink


FILES = {"a.xml": b'<a><item v="1"/><item v="2"/></a>', "x.bin": b"zz", "bad.xml": b"<a><item"}


# ------------------------------------------------------------------ parse + compile


def test_a_mapping_with_lineage_columns_parses_and_compiles() -> None:
    cm = compile_mapping(load_mapping(mapping_with(COLUMNS)))
    assert [c[0] for c in cm.lineage] == ["depot_site", "route"]
    for t in cm.tables:
        assert {"depot_site", "route"} <= set(t.schema.names)


def test_lineage_columns_follow_the_system_columns_in_declaration_order() -> None:
    cm = compile_mapping(load_mapping(small(COLUMNS)))
    names = cm.tables[0].schema.names
    i = names.index("ingested_at")
    assert names[i + 1:i + 3] == ["depot_site", "route"]
    assert names[i + 3:] == ["v"]
    assert str(cm.tables[0].schema.field("route").type) == "int32"


def test_absent_columns_leave_every_schema_as_before() -> None:
    cm = compile_mapping(load_mapping(copy.deepcopy(MAPPING)))
    explicit = compile_mapping(load_mapping(mapping_with({})))
    for a, b in zip(cm.tables, explicit.tables):
        assert a.schema.equals(b.schema)
    assert cm.rejects_schema.names == ["doc_id", "source_bundle", "source_file", "publish_period", "error", "ingested_at"]
    assert not cm.lineage
    for t in cm.tables:
        assert not {"depot_site", "route"} & set(t.schema.names)


# ------------------------------------------------------------------ extraction


@pytest.mark.parametrize(
    "regex, expected",
    [
        (r"(?P<value>[a-z]+)-(?P<other>b)", "north"),
        (r"([a-z]+)-(b)", "north"),
        (r"[a-z]+-b", "north-b"),
    ],
)
def test_value_is_the_named_group_then_group_one_then_the_whole_match(regex: str, expected: str) -> None:
    cm = compile_mapping(load_mapping(small({"c": {"from": "bundle_name", "regex": regex}})))
    assert lineage_values_for(cm, KEY, "north-b_2026-03") == ((expected,), [])


def test_bundle_key_and_bundle_name_read_different_text() -> None:
    cm = compile_mapping(load_mapping(small({
        "by_name": {"from": "bundle_name", "regex": r"lane(?P<value>\d+)"},
        "by_key": {"from": "bundle_key", "regex": r"lane(?P<value>\d+)"},
    })))
    assert lineage_values_for(cm, "lane7/north-b", "north-b") == ((None, "7"), ["by_name"])


def test_int32_values_are_coerced_and_a_bad_one_is_null_and_reported() -> None:
    cm = compile_mapping(load_mapping(small({
        "n": {"from": "bundle_name", "regex": r"(\d+)", "type": "int32"},
        "big": {"from": "bundle_name", "regex": r"(\d+)", "type": "int32"},
    })))
    assert lineage_values_for(cm, "k", "x42") == ((42, 42), [])
    assert lineage_values_for(cm, "k", "x99999999999") == ((None, None), ["n", "big"])


# ------------------------------------------------------------------ rows


def test_the_column_is_on_every_table_member_tables_and_rejects_with_one_value() -> None:
    cm, stats, sink = run(small(COLUMNS), FILES, key="north/lane7/north-b_2026-03")
    assert stats.lineage_columns_unmatched == []
    for table in ("t", "loose", REJECTS_TABLE):
        rows = sink.rows(table)
        assert rows, table
        assert {(r["depot_site"], r["route"]) for r in rows} == {("north", 7)}
    assert sink.rows(REJECTS_TABLE)[0]["error"]
    assert [f.name for f in cm.rejects_schema][-2:] == ["depot_site", "route"]


def test_the_column_is_present_on_shared_row_id_tables_of_the_synthetic_mapping() -> None:
    cm = compile_mapping(load_mapping(mapping_with(COLUMNS)))
    sink = Collect()
    with_bundle = mem_bundle(bundle_files("flat"), key=KEY)
    stats = run_bundle(cm, with_bundle, sink, ingested_at=INGESTED)
    assert stats.lineage_columns_unmatched == []
    for t in cm.dataset_names:
        for r in sink.rows(t):
            assert r["depot_site"] == "north" and r["route"] == 7


def test_no_match_is_null_warned_and_reported_once_per_bundle(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        _cm, stats, sink = run(small(COLUMNS), FILES, key="plain")
    assert stats.lineage_columns_unmatched == ["depot_site", "route"]
    for table in ("t", "loose", REJECTS_TABLE):
        assert all(r["depot_site"] is None and r["route"] is None for r in sink.rows(table))
    assert sum("lineage column" in r.getMessage() for r in caplog.records) == 1


def _metadata(cm: Any, stats: Any, table: str) -> Dict[str, Any]:
    plan = SimpleNamespace(cm=cm)
    writer = SimpleNamespace(uri=lambda t: f"/x/{t}.lance")
    result = SimpleNamespace(deleted={}, versions={})
    return _table_metadata(plan, table, stats, result, writer, cm.schema_for(table), INGESTED)


def test_unmatched_lineage_columns_reach_the_run_metadata_once_beside_publish_period() -> None:
    cm, stats, _ = run(small(COLUMNS), FILES, key="plain")
    rejects = _metadata(cm, stats, REJECTS_TABLE)
    assert rejects["lineage_columns_unmatched"].value == ["depot_site", "route"]
    assert rejects["publish_period_unmatched"] is False
    assert "lineage_columns_unmatched" not in _metadata(cm, stats, "t")


def test_a_matched_bundle_reports_no_unmatched_lineage_columns() -> None:
    cm, stats, _ = run(small(COLUMNS), FILES)
    assert "lineage_columns_unmatched" not in _metadata(cm, stats, REJECTS_TABLE)


# ------------------------------------------------------------------ load errors


def error_text(mapping: Dict[str, Any]) -> str:
    with pytest.raises(MappingError) as e:
        load_mapping(mapping)
    return str(e.value)


@pytest.mark.parametrize("name", [c for c in SYSTEM_COLUMNS] + ["error", "source_bundle"])
def test_a_system_or_rejects_column_name_is_a_load_error(name: str) -> None:
    msg = error_text(small({name: {"from": "bundle_name", "regex": "x"}}))
    assert name in msg and "lineage.columns" in msg


def test_a_name_that_is_a_mapped_column_of_a_table_is_a_load_error_naming_both() -> None:
    msg = error_text(small({"v": {"from": "bundle_name", "regex": "x"}}))
    assert "lineage.columns.v" in msg and "'t'" in msg


def test_a_name_that_is_a_file_companion_column_is_a_load_error() -> None:
    m = small(
        {"photo_ref": {"from": "bundle_name", "regex": "x"}},
        tables={"t": {"rows": "/a/item", "columns": {"photo": {"type": "file", "expr": "@p"}}}},
    )
    assert "photo_ref" in error_text(m)


def test_a_name_that_is_not_an_identifier_is_a_load_error() -> None:
    assert "identifier" in error_text(small({"a-b": {"from": "bundle_name", "regex": "x"}}))


def test_an_invalid_regex_is_a_load_error() -> None:
    assert "does not compile" in error_text(small({"c": {"from": "bundle_name", "regex": "("}}))


def test_an_unknown_source_type_or_key_is_a_load_error() -> None:
    assert error_text(small({"c": {"from": "elsewhere", "regex": "x"}}))
    assert "unknown type" in error_text(small({"c": {"from": "bundle_name", "regex": "x", "type": "blob"}}))
    assert error_text(small({"c": {"from": "bundle_name", "regex": "x", "extra": 1}}))


# ------------------------------------------------------------------ existing datasets


def test_adding_lineage_columns_to_an_existing_dataset_is_a_schema_mismatch(tmp_path: Path) -> None:
    root = tmp_path / "src"
    write_tree(root / "A", bundle_files("flat"))
    from dag_tools.documents.sources import open_source

    src = open_source(str(root), 1)
    before = compile_mapping(load_mapping(copy.deepcopy(MAPPING)))
    after = compile_mapping(load_mapping(mapping_with({"depot_site": COLUMNS["depot_site"]})))
    dest = str(tmp_path / "dest")
    w = LanceWriter(dest)
    w.begin_bundle("A", empty_tables(before))
    with src.open_bundle(src.ref_for("A")) as b:
        run_bundle(before, b, w.sink, ingested_at=INGESTED)
    w.finish()
    with pytest.raises(SchemaMismatch) as e:
        LanceWriter(dest).begin_bundle("B", empty_tables(after))
    assert "columns the mapping adds: depot_site" in str(e.value)
    LanceWriter(dest).begin_bundle("B", empty_tables(before))  # the old mapping still fits
