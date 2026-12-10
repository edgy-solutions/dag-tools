"""Shared fixtures for the lance source tests: a depot document-tables component and a lance pipeline."""
import json
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

import dagster as dg
import duckdb
from dagster.components import build_component_defs

from dag_tools_tests import documents_synthetic as syn

DOC = "depot"
PREFIX = ("depot_db", "depot")
HAS_BUILD_DEFS = hasattr(dg.ComponentLoadContext, "build_defs")


class Depot:
    """A tmp component tree: the depot document-tables component, optionally a lance pipeline."""

    def __init__(self, tmp_path: Path, monkeypatch: Any) -> None:
        self.tmp = tmp_path
        self.monkeypatch = monkeypatch
        self.pkg = "pkg_" + uuid.uuid4().hex[:8]
        self.components = tmp_path / self.pkg / "components"
        self.bundles = tmp_path / "bundles"
        self.out = tmp_path / "out"
        self.warehouse = tmp_path / "warehouse.duckdb"
        self.bundles.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------ writing
    def add_bundle(self, name: str, files: Optional[Dict[str, bytes]] = None, variant: str = "flat") -> Path:
        folder = self.bundles / name
        folder.mkdir(parents=True, exist_ok=True)
        syn.write_tree(folder, files if files is not None else syn.bundle_files(variant))
        return folder

    def write(self, name: str, doc: Dict[str, Any]) -> Path:
        folder = self.components / name
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "component.yaml").write_text(json.dumps(doc))  # JSON is YAML
        return folder

    def doc_attrs(self, **extra: Any) -> Dict[str, Any]:
        attrs: Dict[str, Any] = {
            "name": DOC,
            # The last two parts are the database and the schema a lance pipeline reads.
            "asset_key_prefix": list(PREFIX),
            "source": {"uri": str(self.bundles), "bundle_depth": 1},
            "mapping": syn.MAPPING,
            "destination": {"uri": "../../../out"},
            "checks": {"max_reject_rate": 0.5, "min_file_resolution_rate": 0.3, "unknown_paths": 0},
        }
        attrs.update(extra)
        return attrs

    def dest_config(self) -> Dict[str, Any]:
        return {
            "type": "duckdb", "drivername": "duckdb", "credentials": self.warehouse.as_posix(),
            "database": "warehouse", "schema": "raw",
        }

    def write_doc(self, **extra: Any) -> None:
        self.write("doc", {"type": "dag_tools.DocumentTablesComponent", "attributes": self.doc_attrs(**extra)})

    def write_lance(self, source_config: Dict[str, Any], pipelines: Dict[str, Any], **extra: Any) -> None:
        attrs = {"source_config": source_config, "dest_config": self.dest_config(), "pipelines": pipelines}
        attrs.update(extra)
        self.write("wh", {"type": "dag_tools.components.dlt_pipeline.DltPipelineComponent", "attributes": attrs})

    def load(self) -> dg.Definitions:
        import dlt
        from dag_tools.asset_wrappers import dlt_assets_parsing

        # duckdb is not a destination get_destination builds, and dlt keeps its pipeline
        # state under the data dir: a destination of our own and a data dir per test.
        destination = dlt.destinations.duckdb(self.warehouse.as_posix())
        self.monkeypatch.setattr(dlt_assets_parsing, "get_destination", lambda *a, **k: destination)
        self.monkeypatch.setenv("DLT_DATA_DIR", str(self.tmp / "dlt_data"))
        self.monkeypatch.chdir(self.tmp)
        self.monkeypatch.syspath_prepend(str(self.tmp))
        (self.tmp / self.pkg / "__init__.py").write_text("")
        return build_component_defs(self.components)

    # ------------------------------------------------------------------ running
    def ingest(self, defs: dg.Definitions, partition: str) -> None:
        with dg.instance_for_test() as instance:
            instance.add_dynamic_partitions(f"{DOC}_bundles", [partition])
            result = defs.get_job_def(f"{DOC}_ingest").execute_in_process(
                instance=instance, partition_key=partition
            )
            assert result.success

    def lance_assets(self, defs: dg.Definitions) -> List[Any]:
        return [
            a for a in defs.assets
            if isinstance(a, dg.AssetsDefinition) and "dlt" in a.op.name
        ]

    def load_lance(self, defs: dg.Definitions, raise_on_error: bool = True):
        return dg.materialize(
            self.lance_assets(defs), resources=defs.resources, raise_on_error=raise_on_error
        )

    def query(self, sql: str) -> List[tuple]:
        con = duckdb.connect(str(self.warehouse), read_only=True)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()


def chain_text(exc: BaseException) -> str:
    parts, seen, current = [], set(), exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(f"{type(current).__name__}: {current}")
        current = current.__cause__ or current.__context__
    return " | ".join(parts)
