"""Compare two saved audit reports by logical table. Never connects anywhere."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from dag_tools.datahub_audit.audit import SCHEMA_VERSION, DatasetRecord, parse_urn
from dag_tools.datahub_audit.normalize import differences, normalized_name

Table = Tuple[str, str]


class CompareError(RuntimeError):
    pass


def load_report(path: Path) -> Dict[str, Any]:
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise CompareError(f"cannot read report {path}: {type(exc).__name__}") from None
    if not isinstance(data, dict) or data.get("schema_version") != SCHEMA_VERSION:
        raise CompareError(f"{path}: schema_version is not {SCHEMA_VERSION}")
    return data


class _Side:
    def __init__(self, report: Dict[str, Any]) -> None:
        self.records: Dict[str, DatasetRecord] = {}
        for d in report.get("datasets", []):
            self.records[d["urn"]] = DatasetRecord(
                urn=d["urn"], platform=d["platform"], name=d["name"], env=d["env"],
                instance=d.get("instance"),
            )
        self.edges: List[Tuple[str, str]] = [(e[0], e[1]) for e in report.get("edges", [])]
        for up, down in self.edges:
            for u in (up, down):
                if u not in self.records:
                    p = parse_urn(u)
                    if p:
                        self.records[u] = DatasetRecord(u, p[0], p[1], p[2], None)
        self.table_of: Dict[str, Table] = {
            u: (r.platform, normalized_name(r.platform, r.name, r.instance))
            for u, r in self.records.items()
        }
        self.tables: Dict[Table, Set[str]] = {}
        for u, t in self.table_of.items():
            self.tables.setdefault(t, set()).add(u)

    def logical_edges(self) -> Dict[Tuple[Table, Table], List[List[str]]]:
        out: Dict[Tuple[Table, Table], List[List[str]]] = {}
        for up, down in self.edges:
            if up in self.table_of and down in self.table_of:
                out.setdefault((self.table_of[up], self.table_of[down]), []).append([up, down])
        return out


def _t(t: Table) -> Dict[str, str]:
    return {"platform": t[0], "key": t[1]}


def compare(left: Dict[str, Any], right: Dict[str, Any]) -> Dict[str, Any]:
    ls, rs = _Side(left), _Side(right)
    tables: List[Dict[str, Any]] = []
    for t in sorted(set(ls.tables) | set(rs.tables)):
        lu, ru = ls.tables.get(t, set()), rs.tables.get(t, set())
        if not ru:
            status = "only_left"
        elif not lu:
            status = "only_right"
        elif lu == ru:
            status = "same_urns"
        else:
            status = "different_urns"
        recs = {u: (ls.records.get(u) or rs.records[u]) for u in lu | ru}
        tables.append({
            **_t(t), "status": status, "left_urns": sorted(lu), "right_urns": sorted(ru),
            "differs_in": differences(list(recs.values())) if status == "different_urns" else [],
        })

    le, re_ = ls.logical_edges(), rs.logical_edges()

    def entries(only: Dict[Tuple[Table, Table], Any]) -> List[Dict[str, Any]]:
        res = []
        for (u, d) in sorted(only):
            res.append({
                "upstream": _t(u), "downstream": _t(d),
                "upstream_urns": {"left": sorted(ls.tables.get(u, ())), "right": sorted(rs.tables.get(u, ()))},
                "downstream_urns": {"left": sorted(ls.tables.get(d, ())), "right": sorted(rs.tables.get(d, ()))},
            })
        return res

    only_l = {k: v for k, v in le.items() if k not in re_}
    only_r = {k: v for k, v in re_.items() if k not in le}
    counts = {s: sum(1 for t in tables if t["status"] == s)
              for s in ("only_left", "only_right", "same_urns", "different_urns")}
    counts["edges_only_left"] = len(only_l)
    counts["edges_only_right"] = len(only_r)
    return {
        "schema_version": SCHEMA_VERSION,
        "left_label": left.get("label"),
        "right_label": right.get("label"),
        "counts": counts,
        "tables": tables,
        "edges_only_left": entries(only_l),
        "edges_only_right": entries(only_r),
    }


def has_differences(result: Dict[str, Any]) -> bool:
    c = result["counts"]
    return bool(c["only_left"] or c["only_right"] or c["different_urns"]
                or c["edges_only_left"] or c["edges_only_right"])
