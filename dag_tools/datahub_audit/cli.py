"""`dagtools datahub ...` -- read-only; sends GraphQL queries only.

The report goes to a named local file and nowhere else. The token comes from
an environment variable and is never echoed, logged or written.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import typer

from dag_tools.datahub_audit.audit import audit, read_catalog
from dag_tools.datahub_audit.client import GraphQLReader, ReadError
from dag_tools.datahub_audit.compare import CompareError, compare, has_differences, load_report

datahub_app = typer.Typer(
    name="datahub",
    help="Read-only DataHub audits. Nothing here writes to the catalog.",
    no_args_is_help=True,
)


def _refuse_existing(out: Path) -> None:
    if out.exists():
        typer.echo(f"error: output file already exists: {out}", err=True)
        raise typer.Exit(2)


def _write_private(out: Path, payload: Dict[str, Any]) -> None:
    try:
        fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(json.dumps(payload, indent=2) + "\n")
        os.chmod(out, 0o600)
    except OSError as exc:
        typer.echo(f"error: cannot write {out}: {type(exc).__name__}", err=True)
        raise typer.Exit(2)


@datahub_app.command("audit-urns")
def audit_urns(
    server: str = typer.Option(..., "--server", help="DataHub base URL."),
    out: Path = typer.Option(..., "--out", help="Report file (JSON). Must not exist."),
    token_env: Optional[str] = typer.Option(None, "--token-env", help="Env var holding the token."),
    graphql_path: str = typer.Option("/api/graphql", "--graphql-path"),
    platform: Optional[List[str]] = typer.Option(None, "--platform", help="Scope to a platform; repeatable."),
    domain: Optional[List[str]] = typer.Option(None, "--domain", help="Scope to a domain URN; repeatable."),
    page_size: int = typer.Option(50, "--page-size", min=1, max=500),
    edge_count: int = typer.Option(
        1000, "--edge-count", min=1, max=10000,
        help="Upstream edges read per dataset; a dataset with more is counted as cut short, and exit is 1.",
    ),
    max_pages: int = typer.Option(
        10000, "--max-pages", min=1,
        help="Hard limit on pages read; reaching it with more to read is exit 2 and no report.",
    ),
    max_rps: float = typer.Option(2.0, "--max-rps", help="Requests per second; greater than 0."),
    label: str = typer.Option("unlabelled", "--label", help="Stored in the report."),
) -> None:
    """Report datasets one platform names several ways, and lineage edges ending at stubs.

    Read-only. Describes and judges nothing. Exit 0: no findings and a complete read;
    1: findings, or lineage cut short at --edge-count (the report lists what was skipped);
    2: could not read, including paging that does not advance or reaches --max-pages.
    """
    if max_rps <= 0:
        typer.echo("error: --max-rps must be greater than 0", err=True)
        raise typer.Exit(2)
    _refuse_existing(out)
    token: Optional[str] = None
    if token_env:
        token = os.environ.get(token_env)
        if not token:
            typer.echo(f"error: --token-env names {token_env}, which is unset or empty", err=True)
            raise typer.Exit(2)
    try:
        reader = GraphQLReader(server, token, path=graphql_path, max_rps=max_rps)
        result = read_catalog(
            reader, page_size=page_size, edge_count=edge_count, max_pages=max_pages,
            platforms=set(platform) if platform else None,
            domains=set(domain) if domain else None,
        )
        report = audit(result.records, result.edges, result.extra_records, result.warnings,
                       result.truncated_lineage, result.non_dataset_upstreams)
    except (ReadError, ValueError) as exc:
        typer.echo(f"error: could not read the catalog: {exc}", err=True)
        raise typer.Exit(2)
    _write_private(out, report.to_dict(label, platform, domain))
    c = report.counts()
    typer.echo(
        f"datasets={c['datasets_read']} edges={c['edges_read']} "
        f"split_groups={c['split_groups']} dead_end_edges={c['dead_end_edges']} "
        f"warnings={c['warnings']} lineage_cut_short={c['lineage_cut_short']} "
        f"upstream_edges_skipped={c['upstream_edges_skipped']} "
        f"non_dataset_upstreams={c['non_dataset_upstreams']} out={out}"
    )
    raise typer.Exit(0 if report.is_clean else 1)


@datahub_app.command("compare-urns")
def compare_urns(
    left: Path = typer.Argument(..., help="Saved audit report."),
    right: Path = typer.Argument(..., help="Saved audit report."),
    out: Path = typer.Option(..., "--out", help="Comparison file (JSON). Must not exist."),
) -> None:
    """Compare two saved reports by logical table. Connects to nothing.

    Exit 0: no differences; 1: differences; 2: unreadable file, schema mismatch, existing --out.
    """
    _refuse_existing(out)
    try:
        result = compare(load_report(left), load_report(right))
    except (CompareError, KeyError, TypeError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(2)
    _write_private(out, result)
    c = result["counts"]
    typer.echo(" ".join(f"{k}={v}" for k, v in c.items()) + f" out={out}")
    raise typer.Exit(1 if has_differences(result) else 0)
