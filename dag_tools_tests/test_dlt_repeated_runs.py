"""A dlt pipeline run twice in one process: every run starts from the build-time schema.

The source is built once when definitions load and every run reuses it. dlt's
extract step leaves ``source.schema`` replaced by a clone of the pipeline's
schema, and dagster-dlt 0.29 drops the pipeline's local state before each run.
The second run then failed in extract with ``KeyError: 'name'``.

Each test drops the pipeline's local state between runs itself, as dagster-dlt
0.29 does, so the tests mean the same on older dagster-dlt. Source is sqlite,
destination is duckdb; all names are invented.
"""
import sqlite3

import dagster as dg
import duckdb
import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")

from dagster_dlt.constants import META_KEY_PIPELINE

from dag_tools.asset_wrappers import dlt_assets_parsing
from dag_tools_tests._dlt_component_helpers import load_component

CURSORS = {
    "widgets": {"primary_key": "id", "cursor": "id"},
    "gadgets": {"primary_key": "id", "cursor": "id"},
}


class Env:
    def __init__(self, tmp_path, monkeypatch):
        import dlt

        monkeypatch.setenv("DLT_DATA_DIR", (tmp_path / "dlt_home").as_posix())
        self.tmp_path = tmp_path
        dest = dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix())
        monkeypatch.setattr(dlt_assets_parsing, "get_destination", lambda *a, **k: dest)
        monkeypatch.chdir(tmp_path)
        spec = {
            "name": "again", "dest_schema": "raw", "sources": ["widgets", "gadgets"],
            "table_config": CURSORS, "pipeline_kwargs": {"write_disposition": "merge"},
        }
        self.defs = load_component(
            tmp_path, monkeypatch, pipelines={"p": spec}, tables=("widgets", "gadgets"),
        )
        (self.asset,) = [
            a for a in self.defs.assets
            if isinstance(a, dg.AssetsDefinition)
            and META_KEY_PIPELINE in next(iter(a.metadata_by_key.values()), {})
        ]

    def run(self, only=None):
        selection = None
        if only is not None:
            selection = [k for k in self.asset.keys if k.path[-1] == only]
            assert len(selection) == 1
        return dg.materialize(
            list(self.defs.assets), resources=self.defs.resources, selection=selection,
            raise_on_error=False,
        )

    def drop_local_state(self):
        """What dagster-dlt 0.29 does before every run."""
        next(iter(self.asset.metadata_by_key.values()))[META_KEY_PIPELINE].drop()

    def add_widget(self, row_id):
        con = sqlite3.connect(self.tmp_path / "source.db")
        con.execute(f"INSERT INTO widgets VALUES ({row_id}, 'n')")
        con.commit()
        con.close()

    def ids(self, table):
        con = duckdb.connect((self.tmp_path / "w.duckdb").as_posix(), read_only=True)
        try:
            return sorted(r[0] for r in con.execute(f"select id from raw.{table}").fetchall())
        finally:
            con.close()


def _failure_text(result):
    return " ".join(
        str(e.event_specific_data.error) for e in result.all_events if e.is_step_failure
    )


@pytest.mark.parametrize("second", [None, "widgets"], ids=["full", "subset"])
def test_a_second_run_in_one_process_loads_the_new_rows(tmp_path, monkeypatch, second):
    env = Env(tmp_path, monkeypatch)
    assert env.run().success
    env.add_widget(2)
    env.drop_local_state()
    assert env.run(only=second).success
    assert env.ids("widgets") == [1, 2]
    assert env.ids("gadgets") == [1]


def test_three_runs_in_one_process_each_load_only_their_new_rows(tmp_path, monkeypatch):
    env = Env(tmp_path, monkeypatch)
    assert env.run().success
    for row_id in (2, 3):
        env.add_widget(row_id)
        env.drop_local_state()
        assert env.run().success
    assert env.ids("widgets") == [1, 2, 3]
    assert env.ids("gadgets") == [1]


@pytest.mark.parametrize("second", [None, "widgets"], ids=["full", "subset"])
def test_control_without_the_restore_the_second_run_fails(tmp_path, monkeypatch, second):
    """Remove the restore and the second run fails as it did, so the tests above cannot pass vacuously."""
    monkeypatch.setattr(dlt_assets_parsing, "restore_source_schema", lambda *a, **k: None)
    env = Env(tmp_path, monkeypatch)
    assert env.run().success
    env.add_widget(2)
    env.drop_local_state()
    result = env.run(only=second)
    assert not result.success
    assert "KeyError" in _failure_text(result)
