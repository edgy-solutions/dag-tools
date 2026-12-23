"""Characterization harness: records what DataHub holds and judges nothing.

A difference from a recording means "changed", not "wrong".
"""
from __future__ import annotations

import difflib
import ipaddress
import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Set, Tuple
from urllib.parse import urlparse

from dag_tools.datahub_audit.audit import DatasetRecord, ReadResult, audit
from dag_tools.datahub_audit.normalize import differences, group_key

DIFF_CAP = 400


class HarnessError(RuntimeError):
    """Infrastructure failure (not a "changed" result)."""


def require_loopback(address: str) -> None:
    host = urlparse(address).hostname or ""
    try:
        ok = ipaddress.ip_address(host).is_loopback
    except ValueError:
        ok = host == "localhost"
    if not ok:
        raise HarnessError(f"refusing to run: {address} is not a loopback address")


def records_by_urn(result: ReadResult) -> Dict[str, DatasetRecord]:
    out: Dict[str, DatasetRecord] = {}
    for r in [*result.records, *result.extra_records]:
        if r.present:
            out[r.urn] = r
    return out


def observe(result: ReadResult) -> Dict[str, Any]:
    report = audit(result.records, result.edges, result.extra_records,
                   warnings=result.warnings, truncated_lineage=result.truncated_lineage)
    recs = records_by_urn(result)
    return {
        "datasets": [{"urn": u, "described": r.described, "removed": r.removed}
                     for u, r in sorted(recs.items())],
        "edges": [list(e) for e in sorted({(u, d) for u, d in result.edges})],
        "split_groups": report.split_groups,
        "dead_end_edges": report.dead_end_edges,
        "truncated_lineage": result.truncated_lineage,
        "warnings": sorted(result.warnings),
        # Jobs listed among datasets' upstreams (the Dagster plugin publishes them).
        "non_dataset_upstreams": result.non_dataset_upstreams,
    }


def delta(baseline: Dict[str, Any], after: Dict[str, Any],
          after_records: Dict[str, DatasetRecord],
          baseline_records: Dict[str, DatasetRecord]) -> Dict[str, Any]:
    b = {d["urn"]: d for d in baseline["datasets"]}
    a = {d["urn"]: d for d in after["datasets"]}
    added_all = sorted(set(a) - set(b))
    # Some servers' rollback marks a dataset removed instead of deleting it, so it is still
    # listed. Those are recorded on their own, not as added.
    added = [u for u in added_all if not a[u].get("removed")]
    added_marked_removed = [u for u in added_all if a[u].get("removed")]
    baseline_marked_removed = sorted(u for u in set(a) & set(b)
                                     if a[u].get("removed") and not b[u].get("removed"))
    b_edges = {tuple(e) for e in baseline["edges"]}
    a_edges = {tuple(e) for e in after["edges"]}

    def key(r: DatasetRecord) -> Any:
        return group_key(r.platform, r.name, r.instance)

    counterparts: Dict[str, Any] = {}
    for urn in added:
        rec = after_records[urn]
        same = sorted((r for r in baseline_records.values() if key(r) == key(rec)),
                      key=lambda r: r.urn)
        if not same:
            counterparts[urn] = "no counterpart"
        else:
            counterparts[urn] = {"baseline_urns": [r.urn for r in same],
                                 "differs_in": differences([rec, *same])}
    shared = [{"urn": u, "described_before": b[u]["described"],
               "described_after": a[u]["described"]}
              for u in sorted(set(a) & set(b)) if a[u]["described"] != b[u]["described"]]
    return {
        "added_datasets": added,
        "added_marked_removed": added_marked_removed,
        "baseline_marked_removed": baseline_marked_removed,
        "added_edges": [list(e) for e in sorted(a_edges - b_edges)],
        "removed_datasets": sorted(set(b) - set(a)),
        "counterparts": counterparts,
        "shared_datasets": shared,
    }


def canonical(obj: Any) -> str:
    return json.dumps(obj, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def settle(read: Callable[[], Dict[str, Any]], interval: float = 3.0, cap: float = 120.0,
           sleep: Callable[[float], None] = time.sleep,
           clock: Callable[[], float] = time.monotonic) -> Dict[str, Any]:
    start = clock()
    prev = read()
    while True:
        if clock() - start >= cap:
            raise HarnessError(f"no two equal reads within {cap}s; last read had "
                               f"{len(prev.get('datasets', []))} datasets and "
                               f"{len(prev.get('edges', []))} edges")
        sleep(interval)
        cur = read()
        if canonical(cur) == canonical(prev):
            return cur
        if clock() - start >= cap:
            raise HarnessError(f"no two equal reads within {cap}s; last two reads had "
                               f"{len(prev.get('datasets', []))} and {len(cur.get('datasets', []))} datasets, "
                               f"{len(prev.get('edges', []))} and {len(cur.get('edges', []))} edges")
        prev = cur


def live_urns(obs: Dict[str, Any]) -> Set[str]:
    """The dataset URNs an observation holds that are not marked removed."""
    return {d["urn"] for d in obs.get("datasets", []) if not d.get("removed")}


def settle_on(read: Callable[[], Dict[str, Any]], present: Iterable[str] = (),
              absent: Iterable[str] = (), interval: float = 5.0, cap: float = 180.0,
              stable: int = 3, hold_removed: float = 90.0,
              sleep: Callable[[float], None] = time.sleep,
              clock: Callable[[], float] = time.monotonic) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Reads until every URN in `present` is live, none in `absent` is, and `stable` reads
    in a row are equal. Search indexing lags a write, so equal reads alone can be the old
    state. A URN in `absent` that is still listed, marked removed, may be on its way out
    (a server can mark a rolled-back dataset removed, then delete it): while any is
    listed, the equal reads must also span `hold_removed` seconds. At the cap it returns
    the last read; the info says so and names what was missing or lingering, which then
    shows in the recording instead of failing here."""
    want, gone = set(present), set(absent)
    start = clock()
    prev: Optional[str] = None
    streak = 0
    since = start
    while True:
        cur = read()
        now = clock()
        live = live_urns(cur)
        listed = {d["urn"] for d in cur.get("datasets", [])}
        met = want <= live and not (gone & live)
        key = canonical(cur)
        if met and key == prev:
            streak += 1
        else:
            streak, since = (1 if met else 0), now
        prev = key
        info = {"timed_out": False, "missing": sorted(want - live), "lingering": sorted(gone & live)}
        held = not (gone & listed) or now - since >= hold_removed
        if streak >= stable and held:
            return cur, info
        if now - start >= cap:
            info["timed_out"] = True
            return cur, info
        sleep(interval)


def recipe_document(source_type: str, source_config: Dict[str, Any], server: str,
                    run_id: str, pipeline_name: str) -> Dict[str, Any]:
    require_loopback(server)
    return {
        "pipeline_name": pipeline_name,
        "run_id": run_id,
        "source": {"type": source_type, "config": source_config},
        "sink": {"type": "datahub-rest", "config": {"server": server}},
    }


def file_sink_document(document: Dict[str, Any], filename: Path,
                       graph_server: Optional[str] = None) -> Dict[str, Any]:
    """The same recipe writing to a local file: what it emits, before DataHub merges anything.

    A source that reads the catalog while it runs (dbt's default write semantics, PATCH,
    does) needs a graph even with a file sink: *graph_server* names it as the recipe's
    top-level ``datahub_api``. Only a loopback server is accepted.
    """
    out = {**document, "run_id": document["run_id"] + "-file",
           "sink": {"type": "file", "config": {"filename": str(filename)}}}
    if graph_server is not None:
        require_loopback(graph_server)
        out["datahub_api"] = {"server": graph_server}
    return out


def emitted_dataset_urns(path: Path) -> List[str]:
    """The dataset URNs a recipe's file sink holds as entities (not as upstreams).

    An entity is named by ``entityUrn`` on a change proposal, or by ``urn`` on a
    snapshot; an upstream sits under ``dataset`` and is not counted.
    """
    found = set()

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for k, v in node.items():
                if k in ("entityUrn", "urn") and isinstance(v, str) and v.startswith("urn:li:dataset:"):
                    found.add(v)
                else:
                    walk(v)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(json.loads(path.read_text(encoding="utf-8")))
    return sorted(found)


def urn_list(value: Any) -> List[str]:
    """The URN strings in a `datahub.inputs` metadata value, whatever wrapper holds them."""
    for attr in ("value", "text", "data"):
        if hasattr(value, attr):
            value = getattr(value, attr)
            break
    if isinstance(value, str):
        return [value]
    if isinstance(value, (list, tuple, set)):
        return sorted(u for u in value if isinstance(u, str))
    return []


REFERENCED = ("urn:li:dataset:", "urn:li:chart:", "urn:li:dashboard:")


def emitted_references(path: Path, entity_types: Iterable[str] = ("chart", "dashboard")) -> Dict[str, List[str]]:
    """For each entity of the given types a recipe's file sink holds, the datasets, charts
    and dashboards its aspects name: the chain past the datasets, and upstreams that are
    not in the catalog, which the catalog read (datasets and their edges) does not show."""
    prefixes = tuple(f"urn:li:{t}:" for t in entity_types)
    refs: Dict[str, Set[str]] = {}

    def urns_in(node: Any, out: Set[str]) -> None:
        if isinstance(node, str):
            if node.startswith(REFERENCED):
                out.add(node)
        elif isinstance(node, dict):
            for v in node.values():
                urns_in(v, out)
        elif isinstance(node, list):
            for v in node:
                urns_in(v, out)

    for event in json.loads(path.read_text(encoding="utf-8")):
        if not isinstance(event, dict):
            continue
        urn, body = event.get("entityUrn"), {k: v for k, v in event.items() if k != "entityUrn"}
        if urn is None and isinstance(event.get("proposedSnapshot"), dict):
            snapshot = next(iter(event["proposedSnapshot"].values()), {})
            urn, body = snapshot.get("urn"), snapshot.get("aspects", [])
        if not isinstance(urn, str) or not urn.startswith(prefixes):
            continue
        found = refs.setdefault(urn, set())
        urns_in(body, found)
        found.discard(urn)
    return {u: sorted(r) for u, r in sorted(refs.items())}


def write_recipe(path: Path, document: Dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(canonical(document), encoding="utf-8")
    return path


def ingest_command(cli: Path, recipe: Path) -> List[str]:
    return [str(cli), "ingest", "-c", str(recipe)]


def rollback_command(cli: Path, run_id: str) -> List[str]:
    return [str(cli), "ingest", "rollback", "--run-id", run_id, "-f"]


def hard_delete_command(cli: Path, urn_file: Path) -> List[str]:
    """Remove the listed entities from the database: what is left after a rollback included."""
    return [str(cli), "delete", "by-filter", "--urn-file", str(urn_file), "--hard", "-f"]


def cli_env(server: str, base: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
    require_loopback(server)
    env = dict(os.environ if base is None else base)
    env["DATAHUB_GMS_URL"] = server
    env["DATAHUB_TELEMETRY_ENABLED"] = "false"
    env.pop("DATAHUB_GMS_TOKEN", None)
    return env


def run_cli(argv: List[str], env: Dict[str, str], log: Path, timeout: float = 900) -> None:
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("ab") as fh:
        proc = subprocess.run(argv, env=env, stdout=fh, stderr=subprocess.STDOUT,
                              timeout=timeout, check=False)
    if proc.returncode != 0:
        tail = "\n".join(log.read_text(encoding="utf-8", errors="replace").splitlines()[-40:])
        raise HarnessError(f"{' '.join(argv[1:3])} exited {proc.returncode}; log {log}\n{tail}")


def compare_recording(recorded: Path, observed: Dict[str, Any],
                      out_dir: Optional[Path]) -> Optional[str]:
    text = canonical(observed)
    out_path: Optional[Path] = None
    if out_dir is not None:
        out_path = out_dir / recorded.name
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text, encoding="utf-8")
    if not recorded.exists():
        where = str(out_path) if out_path else "nowhere (DAGTOOLS_CHAR_OUT unset)"
        return f"no recording at {recorded}; the observed record was written to {where}"
    old = recorded.read_text(encoding="utf-8")
    if old == text:
        return None
    lines = list(difflib.unified_diff(old.splitlines(), text.splitlines(),
                                      fromfile=f"recorded/{recorded.name}",
                                      tofile=f"observed/{recorded.name}", n=3, lineterm=""))
    if len(lines) > DIFF_CAP:
        cut = len(lines) - DIFF_CAP
        lines = lines[:DIFF_CAP] + [f"... {cut} more diff lines cut"]
    return (f"changed: {recorded} differs from what DataHub holds now "
            f"(a change, not a judgement)\n" + "\n".join(lines))


def server_info(recording: Dict[str, Any], observed: Dict[str, Any]) -> Optional[str]:
    diffs = [f"{k}: {recording.get(k)} -> {observed.get(k)}"
             for k in ("server", "client") if observed.get(k) != recording.get(k)]
    if not diffs:
        return None
    return "version differs (" + "; ".join(diffs) + ")"
