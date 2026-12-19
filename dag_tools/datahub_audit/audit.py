"""Read the catalog, group URNs by normalized name, find dead-end edges."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

from dag_tools.datahub_audit import queries
from dag_tools.datahub_audit.client import GraphQLReader, ReadError
from dag_tools.datahub_audit.normalize import differences, group_key, normalized_name

SCHEMA_VERSION = 1

_URN = re.compile(r"^urn:li:dataset:\(urn:li:dataPlatform:([^,]+),(.*),([A-Za-z0-9_]+)\)$")


@dataclass
class DatasetRecord:
    urn: str
    platform: str
    name: str
    env: str
    instance: Optional[str]
    described: bool = False
    removed: bool = False
    upstream_urns: List[str] = field(default_factory=list)
    present: bool = True  # False: the server returned no dataset for this URN


@dataclass
class ReadResult:
    records: List[DatasetRecord]
    edges: List[Tuple[str, str]]
    extra_records: List[DatasetRecord]
    warnings: List[str]
    truncated_lineage: List[Dict[str, Any]] = field(default_factory=list)
    # Upstreams that are not datasets (a dataJob, for one): counted, not followed.
    non_dataset_upstreams: int = 0


@dataclass
class AuditReport:
    split_groups: List[Dict[str, Any]]
    dead_end_edges: List[Dict[str, Any]]
    datasets_read: int
    edges_read: int
    warnings: List[str]
    out_of_scope_endpoints: int = 0
    truncated_lineage: List[Dict[str, Any]] = field(default_factory=list)
    non_dataset_upstreams: int = 0
    datasets: List[Dict[str, Any]] = field(default_factory=list)
    edges: List[List[str]] = field(default_factory=list)

    @property
    def has_findings(self) -> bool:
        return bool(self.split_groups or self.dead_end_edges)

    @property
    def is_clean(self) -> bool:
        """No findings and a complete read: a warning (such as truncated lineage) means
        a dead end past the cap would not have been seen."""
        return not (self.has_findings or self.warnings or self.truncated_lineage)

    def counts(self) -> Dict[str, int]:
        return {
            "datasets_read": self.datasets_read,
            "edges_read": self.edges_read,
            "split_groups": len(self.split_groups),
            "dead_end_edges": len(self.dead_end_edges),
            "out_of_scope_endpoints": self.out_of_scope_endpoints,
            "non_dataset_upstreams": self.non_dataset_upstreams,
            "warnings": len(self.warnings),
            "lineage_cut_short": len(self.truncated_lineage),
            "upstream_edges_skipped": sum(
                t["upstream_total"] - t["read"] for t in self.truncated_lineage),
        }

    def to_dict(
        self, label: str = "unlabelled", platforms: Optional[List[str]] = None,
        domains: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "label": label,
            "scope": {"platforms": sorted(platforms or []), "domains": sorted(domains or [])},
            "counts": self.counts(),
            "warnings": self.warnings,
            "truncated_lineage": self.truncated_lineage,
            "datasets": self.datasets,
            "edges": self.edges,
            "split_groups": self.split_groups,
            "dead_end_edges": self.dead_end_edges,
        }


def parse_urn(urn: str) -> Optional[Tuple[str, str, str]]:
    m = _URN.match(urn)
    return (m.group(1), m.group(2), m.group(3)) if m else None


def _record(urn: str, node: Optional[Dict[str, Any]]) -> DatasetRecord:
    parsed = parse_urn(urn)
    node = node or {}
    platform = parsed[0] if parsed else ((node.get("platform") or {}).get("name") or "")
    name = parsed[1] if parsed else (node.get("name") or "")
    env = parsed[2] if parsed else (node.get("origin") or "")
    instance = (node.get("dataPlatformInstance") or {}).get("instanceId")
    return DatasetRecord(
        urn=urn,
        platform=platform,
        name=name,
        env=env,
        instance=instance,
        described=bool(node.get("properties") or node.get("schemaMetadata")),
        removed=bool((node.get("status") or {}).get("removed")),
        present=bool(node),
    )


def read_catalog(
    reader: GraphQLReader,
    page_size: int = 100,
    edge_count: int = 1000,
    platforms: Optional[Set[str]] = None,
    domains: Optional[Set[str]] = None,
    max_pages: int = 10000,
) -> ReadResult:
    records: List[DatasetRecord] = []
    seen: Set[str] = set()
    edges: List[Tuple[str, str]] = []
    warnings: List[str] = []
    filtered: List[DatasetRecord] = []
    scroll_id: Optional[str] = None
    clause: List[Dict[str, Any]] = []
    if platforms:
        clause.append({"field": "platform",
                       "values": [f"urn:li:dataPlatform:{p}" for p in sorted(platforms)]})
    if domains:
        clause.append({"field": "domains", "values": sorted(domains)})
    or_filters = [{"and": clause}] if clause else None
    truncated: List[Dict[str, Any]] = []
    non_dataset = 0
    scroll_ids_used: Set[str] = set()
    pages_read = 0
    while True:
        data = reader.read(
            queries.SCROLL_DATASETS,
            {"count": page_size, "scrollId": scroll_id, "edgeCount": edge_count,
             "orFilters": or_filters},
        )
        page = data.get("scrollAcrossEntities") or {}
        pages_read += 1
        seen_before = len(seen)
        for hit in page.get("searchResults") or []:
            node = (hit or {}).get("entity") or {}
            urn = node.get("urn")
            if not urn or urn in seen:
                continue
            seen.add(urn)
            rec = _record(urn, node)
            if platforms and rec.platform not in platforms:
                filtered.append(rec)
                continue
            lineage = node.get("upstream") or {}
            for rel in lineage.get("relationships") or []:
                up = ((rel or {}).get("entity") or {}).get("urn")
                if up and not up.startswith("urn:li:dataset:"):
                    # A dataset's upstream lineage also lists the jobs that write it;
                    # `dataset(urn:)` has no answer for those, so they are not endpoints.
                    non_dataset += 1
                    continue
                if up:
                    rec.upstream_urns.append(up)
                    edges.append((up, urn))
            total = lineage.get("total") or 0
            if total > edge_count:
                warnings.append(f"edges truncated for {urn}: {total} upstream, read {edge_count}")
                truncated.append({"urn": urn, "upstream_total": total, "read": edge_count})
            records.append(rec)
        scroll_id = page.get("nextScrollId")
        if not scroll_id:
            break
        # A server that hands back a used scroll id, or a page with nothing new, would
        # keep the reader going for ever: stop rather than loop.
        if scroll_id in scroll_ids_used:
            raise ReadError("the server returned a scroll id already used; stopped paging")
        if len(seen) == seen_before:
            raise ReadError("a page added no new dataset but named a next page; stopped paging")
        scroll_ids_used.add(scroll_id)
        if pages_read >= max_pages:
            raise ReadError(
                f"stopped at the page limit ({max_pages} pages, --max-pages) with more to read; "
                "narrow the scope with --platform or --domain, or raise --max-pages"
            )
    extra: List[DatasetRecord] = list(filtered)
    for urn in sorted({e for pair in edges for e in pair} - seen):
        data = reader.read(queries.GET_DATASET, {"urn": urn})
        extra.append(_record(urn, data.get("dataset")))
    return ReadResult(records, edges, extra, warnings, truncated, non_dataset)


def _entry(r: DatasetRecord) -> Dict[str, Any]:
    return {"urn": r.urn, "name": r.name, "env": r.env, "instance": r.instance,
            "described": r.described, "removed": r.removed}


def audit(
    records: List[DatasetRecord],
    edges: List[Tuple[str, str]],
    extra_records: List[DatasetRecord],
    warnings: Optional[List[str]] = None,
    truncated_lineage: Optional[List[Dict[str, Any]]] = None,
    non_dataset_upstreams: int = 0,
) -> AuditReport:
    everyone = {r.urn: r for r in [*records, *extra_records]}
    groups: Dict[Tuple[str, str], List[DatasetRecord]] = {}
    for r in everyone.values():
        groups.setdefault(group_key(r.platform, r.name, r.instance), []).append(r)

    split: List[Dict[str, Any]] = []
    for key in sorted(groups):
        present = [r for r in groups[key] if r.present]
        if len(present) < 2:
            continue
        split.append({
            "platform": key[0],
            "key": key[1],
            "differs_in": differences(present),
            "urns": [_entry(r) for r in sorted(present, key=lambda r: r.urn)],
        })

    dead: List[Dict[str, Any]] = []
    for up, down in edges:
        ru, rd = everyone.get(up), everyone.get(down)
        up_stub = ru is None or not (ru.present and ru.described)
        down_stub = rd is None or not (rd.present and rd.described)
        if not (up_stub or down_stub):
            continue
        stubs = [x for x, bad in ((ru, up_stub), (rd, down_stub)) if bad and x is not None]
        twins: List[str] = []
        for s in stubs:
            for r in groups.get(group_key(s.platform, s.name, s.instance), []):
                if r.urn != s.urn and r.urn not in twins:
                    twins.append(r.urn)
        dead.append({
            "upstream": up,
            "downstream": down,
            "stub": "both" if up_stub and down_stub else ("upstream" if up_stub else "downstream"),
            "group_urns": sorted(twins),
        })
    dead.sort(key=lambda d: (d["upstream"], d["downstream"]))
    datasets = [
        {"urn": r.urn, "platform": r.platform, "name": r.name, "env": r.env,
         "instance": r.instance, "key": normalized_name(r.platform, r.name, r.instance),
         "described": r.described, "removed": r.removed}
        for r in sorted(everyone.values(), key=lambda r: r.urn) if r.present
    ]
    return AuditReport(
        split, dead, len(records), len(edges), list(warnings or []),
        out_of_scope_endpoints=len(extra_records), datasets=datasets,
        edges=[[u, d] for u, d in edges],
        truncated_lineage=list(truncated_lineage or []),
        non_dataset_upstreams=non_dataset_upstreams,
    )
