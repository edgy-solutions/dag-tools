"""The ``dagtools`` console-script entry point.

Top-level Typer app with sub-apps per concern. Phase rollout matches the
recipe — only what's already implemented is wired here, but the surface
is shaped so future sub-commands slot in without breaking flags:

  dagtools registry status [...]   ← Phase 1 step 2, implemented
  dagtools survey [...]            ← Phase 1 step 3, not yet wired
  dagtools canary [...]            ← Phase 1 optional, not yet wired
  dagtools qual {init|classes|...} ← Phase 2, not yet wired

Recipe rule (machine-readable by default):

  > Every command is idempotent and emits machine-readable JSON.

So every command has ``--format`` defaulting to ``json``. ``--format table``
is available for human consumption.
"""
from __future__ import annotations

import json
import sys
from datetime import timedelta
from enum import Enum
from pathlib import Path
from typing import List, Optional

import typer

from .registry import (
    InventoryRegistry,
    StorageSettings,
    compute_staleness,
    layout,
)
from .registry.status import StalenessState


class OutputFormat(str, Enum):
    JSON = "json"
    TABLE = "table"


def _make_stdio_unicode_safe() -> None:
    """Stop the CLI dying on its own output.

    Windows consoles default to cp1252, which cannot encode the box-drawing
    and em-dash characters this CLI prints. ``typer.echo`` then raises
    UnicodeEncodeError *from inside the reporting code* -- and the first
    place that bit was the branch that prints a representative's error, so
    the tool crashed precisely when it had something important to say and
    buried the real failure under an encoding traceback.

    Reconfiguring with ``errors="replace"`` is deliberate: a console that
    cannot render a glyph should show a placeholder, never abort the run.
    Applied here rather than per-string so new output cannot reintroduce
    it. Python >= 3.7 for ``reconfigure``; guarded because stdout may be
    replaced by something without it (pytest capture, some CI shims).
    """
    for stream in ("stdout", "stderr"):
        s = getattr(sys, stream, None)
        reconfigure = getattr(s, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            # Not fatal: worst case we are back to the previous behaviour.
            pass


_make_stdio_unicode_safe()


# --- top-level app ----------------------------------------------------------

app = typer.Typer(
    name="dagtools",
    help=(
        "Dagster Upgrade Regression & Qualification System.\n\n"
        "Configure the registry via --registry / --endpoint-url or the "
        "DAGTOOLS_REGISTRY / DAGTOOLS_S3_ENDPOINT environment variables."
    ),
    no_args_is_help=True,
    add_completion=False,
)


class CliSettings:
    """Carried on ``ctx.obj`` so sub-commands can resolve the registry."""

    def __init__(self, bucket: str, endpoint_url: Optional[str]):
        self.bucket = bucket
        self.endpoint_url = endpoint_url

    def storage_settings(self) -> StorageSettings:
        return StorageSettings(bucket=self.bucket, endpoint_url=self.endpoint_url)

    def registry(self) -> InventoryRegistry:
        return InventoryRegistry.from_settings(self.storage_settings())


@app.callback()
def main(
    ctx: typer.Context,
    registry: Optional[str] = typer.Option(
        None,
        "--registry",
        envvar="DAGTOOLS_REGISTRY",
        help="Registry URI, e.g. 's3://dag-tools' (or just the bucket name).",
    ),
    endpoint_url: Optional[str] = typer.Option(
        None,
        "--endpoint-url",
        envvar="DAGTOOLS_S3_ENDPOINT",
        help="S3 endpoint URL for MinIO. Leave unset for real AWS S3.",
    ),
) -> None:
    """Parse registry config and stash it on ctx.obj for sub-commands.

    The registry is optional HERE and demanded by the sub-commands that
    actually read or write it. Requiring it at the root made
    `dagtools dlt run` -- a local loop against a local file that touches no
    registry at all -- fail asking for a MinIO bucket, which is a worse
    first experience than the thing it was guarding.
    """
    if registry is None:
        ctx.obj = None
        return
    try:
        bucket = layout.parse_registry_uri(registry)
    except ValueError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    ctx.obj = CliSettings(bucket=bucket, endpoint_url=endpoint_url)


def require_registry(ctx: typer.Context) -> "CliSettings":
    """The registry config, or a refusal naming how to supply it."""
    if ctx.obj is None:
        typer.secho(
            "this command needs the registry: pass --registry "
            "(or set DAGTOOLS_REGISTRY), e.g. --registry s3://dag-tools",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)
    return ctx.obj


# --- registry sub-app -------------------------------------------------------

registry_app = typer.Typer(
    name="registry",
    help="Operate on the MinIO/S3 registry that backs the qualification system.",
    no_args_is_help=True,
)
app.add_typer(registry_app)


@registry_app.command("record-image")
def registry_record_image(
    ctx: typer.Context,
    repo: str = typer.Option(..., "--repo", help="Repo the image was built from."),
    sha: str = typer.Option(..., "--sha", help="Git sha of the built commit."),
    image: Optional[List[str]] = typer.Option(
        None, "--image",
        help=(
            "Image reference WITH a digest: repository[:tag]@sha256:<64 hex>. "
            "Repeatable. Any tag is accepted and ignored. Exclusive with --from-file."
        ),
    ),
    from_file: Optional[Path] = typer.Option(
        None, "--from-file",
        help=(
            "Ingest an image-record document CI already published. It must "
            "name --repo and --sha exactly. Exclusive with --image."
        ),
    ),
    format: OutputFormat = typer.Option(
        OutputFormat.JSON, "--format", help="Output format."
    ),
) -> None:
    """Record the image digests CI built for a commit (``image.json``).

    Idempotent for an identical set; a different set for the same commit is
    refused. Never touches ``latest.json``.
    """
    from .image_record import (
        ImageRecordForOtherCommit,
        ImageRecordInvalid,
        build_image_record,
        check_record_names,
        parse_image_record,
    )
    from .registry import ImageRecordMismatch

    def _fail(lines: List[str]) -> None:
        for line in lines:
            typer.secho(f"error: {line}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    if bool(image) == (from_file is not None):
        _fail(["give exactly one of --image and --from-file"])
    settings = require_registry(ctx)
    try:
        if from_file is not None:
            try:
                body = from_file.read_bytes()
            except OSError as e:
                _fail([f"--from-file {str(from_file)!r}: {e.strerror or e}"])
            record = parse_image_record(body)
            check_record_names(record, repo, sha)
        else:
            record = build_image_record(repo, sha, image or [])
    except ImageRecordInvalid as e:
        _fail(e.problems)
    except ImageRecordForOtherCommit as e:
        _fail([str(e)])
    try:
        record = settings.registry().record_image(
            record.repo, record.git_sha, record.images, now=record.recorded_at,
        )
    except ImageRecordInvalid as e:
        _fail(e.problems)
    except ImageRecordMismatch as e:
        _fail([str(e)])
    if format == OutputFormat.JSON:
        typer.echo(record.model_dump_json(indent=2))
    else:
        typer.echo(f"recorded {len(record.images)} image(s) for {repo}@{sha}")
        for i in record.images:
            typer.echo(f"  {i.repository}@{i.digest}")


@registry_app.command("write-image-record")
def registry_write_image_record(
    repo: str = typer.Option(..., "--repo", help="Repo the image was built from."),
    sha: str = typer.Option(..., "--sha", help="Git sha of the built commit."),
    image: List[str] = typer.Option(
        ..., "--image",
        help=(
            "Image reference WITH a digest: repository[:tag]@sha256:<64 hex>. "
            "Repeatable. Any tag is accepted and ignored."
        ),
    ),
    out: Path = typer.Option(..., "--out", help="File to write the record to."),
) -> None:
    """Render an image record to a file. Touches no storage.

    This is what CI calls: the digest is minted by the push and is the one
    fact only CI knows, so something there has to write it down, and the
    runner has no registry credential and is not getting one. So this command
    deliberately does NOT take ``--registry`` and does not go through
    ``require_registry`` -- it opens no connection, reads nothing and writes
    one file. ``record-image --from-file`` is what later ingests the result,
    and it is the command that needs the registry.

    The document is the same ``ImageRecord`` every reader parses, rendered by
    the same renderer, so there is one grammar and one writer. Nothing is
    written when the build refuses: a partial document on disk is a document
    some later step would read.
    """
    from .image_record import ImageRecordInvalid, build_image_record, render_image_record

    try:
        record = build_image_record(repo, sha, list(image))
        body = render_image_record(record)
    except ImageRecordInvalid as e:
        for line in e.problems:
            typer.secho(f"error: {line}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    try:
        out.write_bytes(body)
    except OSError as e:
        typer.secho(f"error: --out {str(out)!r}: {e.strerror or e}",
                    fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    typer.echo(f"wrote {len(record.images)} image(s) for {record.repo}@{record.git_sha} to {out}")


@registry_app.command("status")
def registry_status(
    ctx: typer.Context,
    max_age_hours: float = typer.Option(
        24.0,
        "--max-age-hours",
        help="Inventory older than this is flagged as stale.",
    ),
    format: OutputFormat = typer.Option(
        OutputFormat.JSON, "--format", help="Output format."
    ),
    exit_nonzero_on_stale: bool = typer.Option(
        False,
        "--exit-nonzero-on-stale/--no-exit-nonzero-on-stale",
        help=(
            "When true, exit with code 2 if any repo is stale/missing/unreadable. "
            "Useful for piping into shell-driven fleet gates."
        ),
    ),
) -> None:
    """Report staleness of every repo's ``latest.json``.

    Pass criterion (per the recipe): every fleet repo has a ``latest.json``
    younger than ``--max-age-hours``. Anything else gets flagged.
    """
    settings: CliSettings = ctx.obj
    reg = settings.registry()
    report = compute_staleness(reg, max_age=timedelta(hours=max_age_hours))

    if format == OutputFormat.JSON:
        typer.echo(report.model_dump_json(indent=2))
    else:
        _print_status_table(report)

    if exit_nonzero_on_stale and (
        report.stale_count or report.missing_count or report.unreadable_count
    ):
        raise typer.Exit(code=2)


def _print_status_table(report) -> None:
    """Human-readable table form. Compact and dependency-free; we don't
    pull in rich/tabulate just for this."""
    typer.echo(
        f"registry status @ {report.generated_at.isoformat()} "
        f"(threshold {report.max_age_seconds:.0f}s)"
    )
    typer.echo(
        f"  total={report.repo_count}  fresh={report.fresh_count}  "
        f"stale={report.stale_count}  missing={report.missing_count}  "
        f"unreadable={report.unreadable_count}"
    )
    if not report.repos:
        typer.echo("  (no repos under inventory/)")
        return
    typer.echo("  REPO".ljust(40) + "STATE".ljust(12) + "AGE (s)".rjust(12) + "  SHA")
    for s in report.repos:
        age = f"{s.age_seconds:.0f}" if s.age_seconds is not None else "-"
        sha = s.pointer.git_sha[:12] if s.pointer else "-"
        typer.echo(
            f"  {s.repo[:38]:38s}{s.state.value:12s}{age:>12s}  {sha}"
        )


# --- survey command ---------------------------------------------------------


@app.command("survey")
def survey(
    ctx: typer.Context,
    introspect: bool = typer.Option(
        True,
        "--introspect/--no-introspect",
        help=(
            "Run inventory introspection. Currently the only mode; canary is a "
            "separate command. Default true."
        ),
    ),
    locations: str = typer.Option(
        ...,
        "--locations",
        help=(
            "Path to a workspace.yaml, a .py file, or a module spec "
            "'pkg.mod[:attr]'. Every code location is loaded."
        ),
    ),
    repo: str = typer.Option(..., "--repo", help="Repository name; primary registry partition key."),
    sha: str = typer.Option(..., "--sha", help="Git SHA of this build."),
    build: Optional[str] = typer.Option(
        None, "--build", help="CI build identifier (optional but recommended)."
    ),
    allow_overwrite: bool = typer.Option(
        False, "--allow-overwrite",
        help=(
            "Permit re-publishing the same SHA. Off by default — the recipe "
            "treats per-build keys as immutable. Useful for CI retries when "
            "you genuinely intend to replace the previous publish."
        ),
    ),
    skip_publish: bool = typer.Option(
        False, "--skip-publish",
        help=(
            "Run introspection and emit the result locally but do NOT write "
            "to the registry. Useful for dev iteration and dry runs."
        ),
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format", help="Output format."),
) -> None:
    """Publish a per-build structural inventory for one repo to the registry.

    Recipe rule: a load failure fails the Jenkins stage and **nothing is
    published** — the registry never contains an inventory for code that
    doesn't load. Exits non-zero on load failure.
    """
    # Lazy import — keeps `dagtools registry status` fast and free of
    # any dagster dependency.
    from .survey import run_survey
    from .survey.publisher import _detect_dagster_version, _detect_dagtools_version

    if not introspect:
        typer.secho(
            "error: --no-introspect disables the only currently-supported mode",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    outcome = run_survey(
        locations_spec=locations,
        repo=repo,
        git_sha=sha,
        registry=registry,
        build_id=build,
        dagster_version=_detect_dagster_version(),
        dagtools_version=_detect_dagtools_version(),
        allow_overwrite=allow_overwrite,
        skip_publish=skip_publish,
    )

    payload = {
        "published": outcome.published,
        "pointer_sha": outcome.pointer_sha,
        "artifacts_written": outcome.artifacts_written,
        "load_validation": outcome.load_validation.model_dump(mode="json"),
    }

    if format == OutputFormat.JSON:
        typer.echo(json.dumps(payload, indent=2, default=str))
    else:
        _print_survey_table(outcome)

    if not outcome.load_validation.loads:
        raise typer.Exit(code=2)


def _print_survey_table(outcome) -> None:
    lv = outcome.load_validation
    typer.echo(
        f"survey @ {lv.timestamp.isoformat()}  "
        f"loaded={len(lv.locations)}  failed={len(lv.failures)}  "
        f"warnings={len(lv.warnings)}  published={outcome.published}"
    )
    if lv.failures:
        typer.echo("  FAILURES:")
        for f in lv.failures:
            typer.echo(f"    - {f.name} ({f.source}): {f.error}")
    if lv.locations:
        typer.echo("  LOCATIONS:")
        for loc in lv.locations:
            typer.echo(
                f"    - {loc.name}  assets={loc.asset_count or 0}  "
                f"sensors={loc.sensor_count or 0}  schedules={loc.schedule_count or 0}  "
                f"checks={loc.asset_check_count or 0}"
            )
    if outcome.published:
        typer.echo(f"  PUBLISHED: pointer_sha={outcome.pointer_sha}")
        typer.echo(f"  ARTIFACTS: {', '.join(outcome.artifacts_written)}")


# --- qual sub-app -----------------------------------------------------------


qual_app = typer.Typer(
    name="qual",
    help=(
        "Orchestrate a Dagster upgrade qualification (Phase 2): manifest "
        "creation (Q0), equivalence-class matrix (Q1), baseline/candidate "
        "runs through the k8s test deployment (Q2/Q4), preflight checks "
        "(Q3), synthetic probes (Q5), and the verdict (Q6)."
    ),
    no_args_is_help=True,
)
app.add_typer(qual_app)


@qual_app.command("init")
def qual_init(
    ctx: typer.Context,
    qual_id: str = typer.Option(
        ..., "--id", help="Qualification identifier, e.g. '2026-06-15-dagster-1.12'."
    ),
    baseline_version: str = typer.Option(
        ..., "--baseline", help="Baseline Dagster version, e.g. '1.10.6'."
    ),
    candidate_version: str = typer.Option(
        ..., "--candidate", help="Candidate Dagster version, e.g. '1.12.1'."
    ),
    baseline_pins: Optional[Path] = typer.Option(
        None, "--baseline-pins",
        help="YAML file of baseline pins, e.g. {dagster-dbt: 0.27.0, dbt-core: 1.8.5}.",
    ),
    candidate_pins: Optional[Path] = typer.Option(
        None, "--candidate-pins",
        help="YAML file of candidate pins.",
    ),
    graphql_url: Optional[str] = typer.Option(
        None, "--graphql-url",
        help="Test deployment Dagster GraphQL endpoint. Recorded for Q2/Q3/Q4.",
    ),
    graphql_auth_env: Optional[str] = typer.Option(
        None, "--graphql-auth-env",
        help="Env var name containing the bearer token for the GraphQL endpoint.",
    ),
    location_name: Optional[str] = typer.Option(
        None, "--location-name",
        help=(
            "Code-location name the test deployment exposes for Q2/Q4 "
            "representative launches (e.g. the user-deployment name, or "
            "'demo_defs.py' for a local `dagster dev -f demo_defs.py`). "
            "Required for `qual run` to target the right location — the "
            "launcher falls back to 'default' otherwise, which real "
            "deployments never use."
        ),
    ),
    job_name: Optional[str] = typer.Option(
        None, "--job-name",
        help="Job to launch reps through. Defaults to Dagster's '__ASSET_JOB'.",
    ),
    sha_metadata_key: str = typer.Option(
        "git_sha", "--sha-metadata-key",
        help=(
            "Key stamped into workspace.yaml grpc_server.additional_metadata "
            "holding the code location's git sha (preflight matches it to the pins)."
        ),
    ),
    repo_metadata_key: str = typer.Option(
        "repo", "--repo-metadata-key",
        help=(
            "Key stamped into workspace.yaml grpc_server.additional_metadata "
            "naming the code location's repo (matched to inventory_pins)."
        ),
    ),
    image_metadata_key: str = typer.Option(
        "image", "--image-metadata-key",
        help=(
            "displayMetadata key carrying each code location's image reference "
            "(Dagster's own name is 'image'; preflight matches its digest)."
        ),
    ),
    sha_tag_prefix: str = typer.Option(
        "sha-", "--sha-tag-prefix",
        help="Prefix of an image tag that names a git sha (docker/metadata-action type=sha).",
    ),
    waive_unverified_location: List[str] = typer.Option(
        [], "--waive-unverified-location",
        help=(
            "NAME=REASON, repeatable. Accept a code location that reports no "
            "image digest, sha tag or stamp. The reason is recorded in the "
            "immutable manifest; there is no Q6 flag for this."
        ),
    ),
    image_record_template: List[str] = typer.Option(
        [], "--image-record-template",
        help=(
            "REPO=TEMPLATE, repeatable. Where to read a pin's image record; "
            "TEMPLATE holds {repo} and {sha}, filled from the pin. The "
            "record's sha256 is pinned into the manifest."
        ),
    ),
    image_record: List[str] = typer.Option(
        [], "--image-record",
        help=(
            "REPO=PATH_OR_URL, repeatable. Explicit image record source for "
            "one pin (https URL or local path); beats the template."
        ),
    ),
    staging_overrides: Optional[str] = typer.Option(
        None, "--staging-overrides",
        help="Pointer (typically s3://...) to the staging resource override config.",
    ),
    probe_config: Optional[Path] = typer.Option(
        None, "--probe-config",
        help=(
            "YAML file supplying probe IO manager constructor config "
            "(io_manager_config / io_manager_config_by_class). Values are "
            "literals or {env: VAR_NAME} for secrets."
        ),
    ),
    prefer_tag: str = typer.Option(
        "regression", "--prefer-tag",
        help="When picking representatives, prefer assets tagged with this.",
    ),
    reps_per_class: int = typer.Option(
        2, "--reps-per-class",
        help="Representatives to pick per equivalence class (Q1).",
    ),
    local_path: Optional[Path] = typer.Option(
        None, "--local-path",
        help="Override local manifest path (default ~/.dagtools/quals/<id>/manifest.yaml).",
    ),
    allow_overwrite: bool = typer.Option(
        False, "--allow-overwrite",
        help="Allow re-initializing an existing qual_id. Off by default.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Pin the registry snapshot + version pair into a qualification manifest."""
    # Lazy imports — keep registry-only commands lightweight.
    from .qualify import (
        Deployment,
        LocationWaiver,
        QualificationManifest,
        Selection,
        VersionTarget,
        create_qualification,
    )

    waivers = _parse_waivers(waive_unverified_location)
    record_templates = _parse_repo_map("--image-record-template", image_record_template)
    record_sources = _parse_repo_map("--image-record", image_record)
    baseline_pins_dict = _load_pins_file(baseline_pins)
    candidate_pins_dict = _load_pins_file(candidate_pins)
    probe_settings = _load_probe_config(probe_config)

    auth = f"env:{graphql_auth_env}" if graphql_auth_env else None

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        manifest = create_qualification(
            qual_id=qual_id,
            registry=registry,
            baseline=VersionTarget(dagster=baseline_version, pins=baseline_pins_dict),
            candidate=VersionTarget(dagster=candidate_version, pins=candidate_pins_dict),
            deployment=Deployment(
                graphql_url=graphql_url, auth=auth,
                location_name=location_name, job_name=job_name,
                sha_metadata_key=sha_metadata_key,
                repo_metadata_key=repo_metadata_key,
                image_metadata_key=image_metadata_key,
                sha_tag_prefix=sha_tag_prefix,
                unverified_waivers=[
                    LocationWaiver(location=n, reason=r) for n, r in waivers
                ],
            ),
            staging_overrides=staging_overrides,
            selection=Selection(prefer_tag=prefer_tag, reps_per_class=reps_per_class),
            probes=probe_settings,
            image_record_templates=record_templates,
            image_record_sources=record_sources,
            local_path=local_path,
            allow_overwrite=allow_overwrite,
        )
    except Exception as e:
        typer.secho(f"error: qual init failed: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    if format == OutputFormat.JSON:
        typer.echo(manifest.model_dump_json(indent=2, by_alias=True))
    else:
        _print_manifest_table(manifest)


def _parse_waivers(rows: List[str]) -> List[tuple]:
    """``NAME=REASON`` rows. The first ``=`` splits; both sides are required."""
    out = []
    for row in rows:
        name, sep, reason = row.partition("=")
        if not sep or not name.strip() or not reason.strip():
            typer.secho(
                f"error: --waive-unverified-location {row!r}: expected "
                "NAME=REASON with both sides non-empty",
                fg=typer.colors.RED, err=True,
            )
            raise typer.Exit(code=2)
        out.append((name.strip(), reason.strip()))
    return out


def _parse_repo_map(flag: str, rows: List[str]) -> dict:
    """``REPO=VALUE`` rows. The first ``=`` splits; a repeated REPO is refused."""
    out: dict = {}
    for row in rows:
        repo, sep, value = row.partition("=")
        if not sep or not repo.strip() or not value.strip():
            typer.secho(
                f"error: {flag} {row!r}: expected REPO=VALUE with both sides non-empty",
                fg=typer.colors.RED, err=True,
            )
            raise typer.Exit(code=2)
        repo = repo.strip()
        if repo in out:
            typer.secho(
                f"error: {flag} names repo {repo!r} twice",
                fg=typer.colors.RED, err=True,
            )
            raise typer.Exit(code=2)
        out[repo] = value.strip()
    return out


def _load_pins_file(path: Optional[Path]) -> dict:
    """Parse a pins YAML file into a flat dict. Empty / missing returns {}."""
    if path is None:
        return {}
    import yaml
    try:
        with path.open() as f:
            doc = yaml.safe_load(f) or {}
    except Exception as e:
        typer.secho(
            f"error: failed to read pins file {path}: {e}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)
    if not isinstance(doc, dict):
        typer.secho(
            f"error: pins file {path} must contain a mapping at top level",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)
    # All values to strings for stable diffing.
    return {str(k): str(v) for k, v in doc.items()}


def _load_probe_config(path: Optional[Path]):
    """Parse + validate a ``--probe-config`` YAML into ``ProbeSettings``.

    Any failure is a clean non-zero exit with the message, never a traceback.
    """
    from .qualify import ProbeSettings

    if path is None:
        return ProbeSettings()
    import yaml
    try:
        with path.open(encoding="utf-8") as f:
            doc = yaml.safe_load(f) or {}
    except Exception as e:
        typer.secho(
            f"error: failed to read probe config {path}: {e}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)
    if not isinstance(doc, dict):
        typer.secho(
            f"error: probe config {path} must contain a mapping at top level",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)
    try:
        return ProbeSettings.model_validate(doc)
    except Exception as e:
        typer.secho(
            f"error: invalid probe config {path}: {e}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)


def _print_manifest_table(manifest) -> None:
    typer.echo(f"qual init: {manifest.qual_id} @ {manifest.created_at.isoformat()}")
    typer.echo(
        f"  versions: baseline={manifest.baseline.dagster}  "
        f"candidate={manifest.candidate.dagster}"
    )
    typer.echo(f"  inventory pinned: {len(manifest.inventory_pins)} repo(s)")
    for pin in manifest.inventory_pins:
        sha = pin.git_sha[:12] if pin.git_sha else "-"
        typer.echo(f"    - {pin.repo:40s}  sha={sha}")
    if manifest.co_upgrade_risks:
        typer.echo(f"  co_upgrade_risks: {len(manifest.co_upgrade_risks)}")
        for r in manifest.co_upgrade_risks:
            typer.echo(
                f"    - [{r.severity:7s}] {r.lib}: "
                f"{r.from_version} -> {r.to_version}"
            )
    else:
        typer.echo("  co_upgrade_risks: none")
    if manifest.deployment.graphql_url:
        typer.echo(f"  deployment: {manifest.deployment.graphql_url}")


@qual_app.command("classes")
def qual_classes(
    ctx: typer.Context,
    qual_id: str = typer.Option(
        ..., "--id", help="Qualification identifier (must already exist via 'qual init')."
    ),
    allow_overwrite: bool = typer.Option(
        False, "--allow-overwrite",
        help="Allow re-publishing the class matrix for this qual_id.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Build and publish the fleet equivalence-class matrix (Q1)."""
    # Lazy import — qual classes pulls the inventory schema, no need to
    # pay that on every `dagtools registry status`.
    from .classes import build_class_matrix, publish_class_matrix

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        matrix = build_class_matrix(qual_id, registry=registry)
        publish_class_matrix(
            matrix, registry=registry, allow_overwrite=allow_overwrite,
        )
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(f"error: qual classes failed: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    if format == OutputFormat.JSON:
        typer.echo(matrix.model_dump_json(indent=2))
    else:
        _print_classes_table(matrix)


def _print_classes_table(matrix) -> None:
    typer.echo(
        f"classes for {matrix.qual_id} @ {matrix.generated_at.isoformat()}"
    )
    typer.echo(
        f"  assets={matrix.asset_count}  classes={matrix.class_count}  "
        + "  ".join(
            f"{k}={v}" for k, v in matrix.coverage_by_runnability.items()
        )
    )
    typer.echo(
        "  staging: "
        + "  ".join(
            f"{k}={v}" for k, v in matrix.coverage_by_staging_need.items()
        )
        + f"  launchable_now={matrix.launchable_now_count}"
    )
    typer.echo()
    typer.echo("  HASH         SIZE  REPOS  REPS  COMPUTE      IO MANAGER")
    for cls in matrix.classes:
        io = (cls.key.io_manager_class or "—").rsplit(".", 1)[-1]
        compute = cls.key.compute_kind or "—"
        typer.echo(
            f"  {cls.class_hash}  "
            f"{cls.member_count:4d}  "
            f"{cls.member_repo_count:5d}  "
            f"{len(cls.representatives):4d}  "
            f"{compute[:11]:11s}  {io}"
        )


@qual_app.command("run")
def qual_run(
    ctx: typer.Context,
    qual_id: str = typer.Option(..., "--id", help="Qualification identifier."),
    side: str = typer.Option(
        ..., "--side",
        help="Which side to run: 'baseline' or 'candidate'.",
    ),
    retry_failed: bool = typer.Option(
        False, "--retry-failed",
        help="Re-launch representatives currently in FAILED state.",
    ),
    only_class: Optional[str] = typer.Option(
        None, "--only-class",
        help="Restrict the run to one equivalence class (the 12-char hash).",
    ),
    poll_interval: float = typer.Option(
        5.0, "--poll-interval",
        help="Seconds between run-status polls.",
    ),
    poll_timeout: float = typer.Option(
        1800.0, "--poll-timeout",
        help="Per-rep poll timeout in seconds.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Q2/Q4: launch representatives through the test deployment, poll
    to completion, persist run records, mirror state for resumability."""
    if side not in ("baseline", "candidate"):
        typer.secho(
            f"error: --side must be 'baseline' or 'candidate', got {side!r}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    # Lazy imports — runs pulls dagster's graphql layer, no need to pay
    # that cost on registry-only commands.
    from .runs import run_side

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        outcome = run_side(
            qual_id=qual_id,
            side=side,
            registry=registry,
            poll_interval_seconds=poll_interval,
            poll_timeout_seconds=poll_timeout,
            retry_failed=retry_failed,
            only_class=only_class,
        )
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(f"error: qual run failed: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    # Q2 item 4: the IO round-trip pass. It never changes this command's
    # exit status or its JSON stdout; its own result is on stderr and in the
    # registry (read by `qual report`).
    rt_line = _run_roundtrip_pass(
        qual_id, side, registry, poll_interval, poll_timeout,
        retry_failed, only_class,
    )

    if format == OutputFormat.JSON:
        typer.echo(outcome.summary.model_dump_json(indent=2))
    else:
        _print_run_table(outcome)
    if rt_line:
        typer.secho(rt_line, err=True)

    if outcome.summary.failed or outcome.summary.launched or outcome.summary.pending:
        # Non-zero exit on any non-terminal-or-failed state so CI can gate.
        raise typer.Exit(code=2)


def _run_roundtrip_pass(
    qual_id, side, registry, poll_interval, poll_timeout, retry_failed, only_class,
) -> str:
    """Run the round-trip pass; return one summary line for stderr.
    Any failure here is reported, never raised: the representative pass has
    already banked its records."""
    from .runs import run_roundtrip_side

    try:
        rt = run_roundtrip_side(
            qual_id, side, registry=registry,
            poll_interval_seconds=poll_interval,
            poll_timeout_seconds=poll_timeout,
            retry_failed=retry_failed, only_class=only_class,
        )
    except Exception as e:  # noqa: BLE001
        return f"round-trip pass failed: {e}"
    if not rt.recorded:
        return rt.note or "round-trip pass recorded nothing"
    s = rt.summary
    return (
        f"round-trip: probes={s.probe_total} passed={s.passed} failed={s.failed} "
        f"launched={s.launched} pending={s.pending} skipped={s.skipped}"
    )


def _print_run_table(outcome) -> None:
    s = outcome.summary
    typer.echo(
        f"qual run: {s.qual_id} side={s.side}  "
        f"total={s.rep_total}  passed={s.passed}  failed={s.failed}  "
        f"launched={s.launched}  pending={s.pending}  skipped={s.skipped}"
    )
    for rep in outcome.state.reps.values():
        ak = "/".join(rep.asset_key)
        status = rep.status.value if hasattr(rep.status, "value") else str(rep.status)
        typer.echo(
            f"  [{status:9s}] {rep.class_hash}  {rep.repo:30s}  {ak}  "
            f"run={rep.run_id or '-'}"
        )
        # Surface the failure reason inline — otherwise a failed/skipped rep
        # shows no cause and the operator has to dig into the state file.
        if rep.error:
            typer.echo(f"      └─ {rep.error}")


@qual_app.command("stage")
def qual_stage(
    ctx: typer.Context,
    qual_id: str = typer.Option(..., "--id", help="Qualification identifier."),
    side: str = typer.Option(
        ..., "--side",
        help="Which side to stage: 'baseline' or 'candidate'.",
    ),
    plan_only: bool = typer.Option(
        False, "--plan",
        help="Print the selection and groups; launch and write nothing.",
    ),
    force: bool = typer.Option(
        False, "--force",
        help="Launch again even when this side already PASSED for the same selection.",
    ),
    max_keys: Optional[int] = typer.Option(
        None, "--max-keys",
        help="Refuse to launch when the selection exceeds this many keys.",
    ),
    poll_interval: float = typer.Option(
        5.0, "--poll-interval", help="Seconds between run-status polls.",
    ),
    timeout: float = typer.Option(
        1800.0, "--timeout", help="Per-group poll timeout in seconds.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Materialize the computed upstreams Q2's representatives load as inputs.

    Run once per side, before `qual run`. One run per partition group
    (usually one). Uses the manifest's staging overrides so staged outputs
    land where Q2 reads them. Not compared by Q6.
    """
    if side not in ("baseline", "candidate"):
        typer.secho(
            f"error: --side must be 'baseline' or 'candidate', got {side!r}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    from .stage import run_stage

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        outcome = run_stage(
            qual_id=qual_id,
            side=side,
            registry=registry,
            plan_only=plan_only,
            force=force,
            max_keys=max_keys,
            poll_interval_seconds=poll_interval,
            poll_timeout_seconds=timeout,
        )
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(f"error: qual stage failed: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    if format == OutputFormat.JSON:
        typer.echo(outcome.model_dump_json(indent=2))
    else:
        _print_stage_table(outcome)

    if outcome.status in ("failed", "incomplete"):
        raise typer.Exit(code=2)


def _print_stage_table(outcome) -> None:
    p = outcome.plan
    typer.echo(
        f"qual stage: {outcome.qual_id} side={outcome.side}  "
        f"status={outcome.status}  keys={p.key_count}  "
        f"groups={len(p.groups)}  selection={p.selection_hash}"
    )
    states = {g.group_key: g for g in (outcome.state.groups if outcome.state else [])}
    for g in p.groups:
        st = states.get(g.group_key)
        status = st.status.value if st else "planned"
        typer.echo(
            f"  [{status:9s}] {g.group_key}  keys={len(g.selection)}  "
            f"partition={g.partition_key or '-'}  run={(st.run_id if st else None) or '-'}"
        )
        if st and st.error:
            typer.echo(f"      └─ {st.error}")
    for label, items in (
        ("unknown reps (re-survey)", p.unknown_reps),
        ("unknown closure keys", ["/".join(k) for k in p.unknown_closure_keys]),
        ("unstageable keys", ["/".join(k.asset_key) for k in p.unstageable_keys]),
        ("uncovered cross-group keys",
         ["/".join(k.asset_key) for k in p.uncovered_cross_group_keys]),
    ):
        if items:
            typer.echo(f"  {label}: {len(items)}")
            for it in items:
                typer.echo(f"      {it}")
    typer.echo(
        f"  reps ready={len(outcome.reps_ready)}  "
        f"not ready={len(outcome.reps_not_ready)}"
    )


@qual_app.command("preflight")
def qual_preflight(
    ctx: typer.Context,
    qual_id: str = typer.Option(..., "--id", help="Qualification identifier."),
    side: str = typer.Option(
        ..., "--side",
        help="Which side to preflight: 'baseline' or 'candidate'.",
    ),
    sample_size: int = typer.Option(
        5, "--sample-size",
        help=(
            "Number of PASSED baseline runs to spot-check via GraphQL on "
            "the candidate side (event-log back-compat check). Ignored on "
            "the baseline side."
        ),
    ),
    allow_overwrite: bool = typer.Option(
        False, "--allow-overwrite",
        help="Allow re-publishing the preflight report after fixing failures.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Q3: gate the test deployment is ready for baseline/candidate work.

    Three checks:
      1. Deployment version matches the manifest's baseline/candidate.
      2. Every code location is loaded (fleet-wide load validation under
         the side's Dagster, on real infrastructure).
      3. (Candidate only) Sampled baseline runs still render — the
         event-log back-compat spot check.
    """
    if side not in ("baseline", "candidate"):
        typer.secho(
            f"error: --side must be 'baseline' or 'candidate', got {side!r}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    from .preflight import publish_preflight_report, run_preflight

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        report = run_preflight(
            qual_id=qual_id, side=side,
            registry=registry,
            run_sample_size=sample_size,
        )
        publish_preflight_report(
            report, registry=registry, allow_overwrite=allow_overwrite,
        )
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(
            f"error: qual preflight failed: {e}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    if format == OutputFormat.JSON:
        typer.echo(report.model_dump_json(indent=2))
    else:
        _print_preflight_table(report)

    if not report.passed:
        raise typer.Exit(code=2)


def _print_preflight_table(report) -> None:
    typer.echo(
        f"qual preflight: {report.qual_id} side={report.side}  "
        f"version: deployment={report.deployment_version!r} expected={report.expected_version!r}  "
        f"passed={'YES' if report.passed else 'NO'}"
    )
    for check in report.checks:
        mark = "PASS" if check.passed else "FAIL"
        typer.echo(f"  [{mark}] {check.name}: {check.detail}")
    unsatisfied = [p for p in report.pinned_repos if not p.matched]
    for p in unsatisfied:
        typer.echo(
            f"    pin {p.repo}: {p.outcome or 'unsatisfied'} "
            f"expected={p.expected_sha!r} deployed={p.deployed_sha!r} "
            f"digest={p.deployed_digest!r} location={p.location_name!r}"
        )
    for i in getattr(report, "location_identities", []):
        extra = f" ({i.waiver_reason})" if i.waiver_reason else ""
        typer.echo(
            f"    location {i.location_name}: {i.outcome}"
            f"{' via ' + i.source if i.source else ''}{extra}"
        )
    if report.unused_waivers:
        typer.echo("    unused waivers: " + ", ".join(report.unused_waivers))


@qual_app.command("report")
def qual_report(
    ctx: typer.Context,
    qual_id: str = typer.Option(..., "--id", help="Qualification identifier."),
    accept_co_upgrade_risks: bool = typer.Option(
        False, "--accept-co-upgrade-risks",
        help=(
            "Operator opt-in: every co_upgrade_risk in the manifest has been "
            "separately validated or pinned back. Without this flag, any "
            "risk in the manifest blocks GO."
        ),
    ),
    accept_synthetic_coverage_missing: bool = typer.Option(
        False, "--accept-synthetic-coverage-missing",
        help=(
            "Operator opt-in: some SYNTHETIC_REQUIRED classes have no probe "
            "coverage yet (probes not passed on both sides). Required to GO "
            "while any such class remains. Never excuses a failing or "
            "divergent probe."
        ),
    ),
    accept_roundtrip_missing: bool = typer.Option(
        False, "--accept-roundtrip-missing",
        help=(
            "Operator opt-in: some RUNNABLE classes have no round-trip "
            "coverage (probe not generated, deployed or passed on both "
            "sides). Required to GO while any such class remains. Never "
            "excuses a probe that failed on one side or loaded a different "
            "type or columns."
        ),
    ),
    accept_orchestration_deferred: bool = typer.Option(
        False, "--accept-orchestration-deferred",
        help=(
            "Operator opt-in: orchestration snapshot diffs are not "
            "produced yet. Required to GO until orchestration support lands."
        ),
    ),
    allow_overwrite: bool = typer.Option(
        False, "--allow-overwrite",
        help="Allow re-publishing the verdict for this qual_id.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Q6: build the GO/NO-GO verdict from all qualification artifacts."""
    from .verdict import GapAcceptance, build_verdict, publish_verdict

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        verdict = build_verdict(
            qual_id=qual_id,
            registry=registry,
            gaps=GapAcceptance(
                co_upgrade_risks=accept_co_upgrade_risks,
                synthetic_coverage_missing=accept_synthetic_coverage_missing,
                orchestration_deferred=accept_orchestration_deferred,
                roundtrip_missing=accept_roundtrip_missing,
            ),
        )
        publish_verdict(
            verdict, registry=registry, allow_overwrite=allow_overwrite,
        )
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(f"error: qual report failed: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    if format == OutputFormat.JSON:
        typer.echo(verdict.model_dump_json(indent=2))
    else:
        _print_verdict_table(verdict)

    # NO_GO -> exit 2 so CI / shell scripts can gate.
    if verdict.status.value != "go":
        raise typer.Exit(code=2)


def _print_verdict_table(verdict) -> None:
    headline = "GO" if verdict.status.value == "go" else "NO-GO"
    typer.echo(
        f"qual report: {verdict.qual_id}  "
        f"baseline={verdict.baseline_version}  candidate={verdict.candidate_version}  "
        f"=> {headline}"
    )
    typer.echo(
        f"  classes={verdict.class_count}  "
        f"runnable={verdict.runnable_classes_total} (red={len(verdict.runnable_classes_red)})  "
        f"synthetic={verdict.synthetic_classes_total}  "
        f"observe_only={verdict.observe_only_classes_total}"
    )
    if verdict.blocking_issues:
        typer.echo("  Blocking issues:")
        for issue in verdict.blocking_issues:
            typer.echo(f"    - {issue}")


@qual_app.command("synthetic")
def qual_synthetic(
    ctx: typer.Context,
    qual_id: str = typer.Option(..., "--id", help="Qualification identifier."),
    skip_publish: bool = typer.Option(
        False, "--skip-publish",
        help="Write probe modules locally but do NOT push to the registry.",
    ),
    skip_local: bool = typer.Option(
        False, "--skip-local",
        help="Push to registry but do NOT write a local copy.",
    ),
    local_path: Optional[Path] = typer.Option(
        None, "--local-path",
        help="Override local probes directory (default ~/.dagtools/quals/<id>/probes/).",
    ),
    allow_overwrite: bool = typer.Option(
        False, "--allow-overwrite",
        help="Allow re-publishing the probe bundle for this qual_id.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Q5: generate synthetic probe modules for every SYNTHETIC_REQUIRED
    class so the operator can deploy them to the dag-tools-probes
    code location.

    What runs:
      1. Read the manifest + class matrix.
      2. For each SYNTHETIC_REQUIRED class, generate a self-contained
         Python module: real IO manager FQN, deterministic dict payload,
         upstream + downstream asset pair, with a fallback to
         InMemoryIOManager so the code location always loads.
      3. Write the bundle to BOTH the registry and a local directory
         the operator pulls from.

    Each RUNNABLE class that has an IO manager (and is not dbt) also gets
    a round-trip probe module `roundtrip_<short>.py`, which `qual run`
    launches after the representative pass to load that run's output back
    through the real IO manager. Classes that get none are listed.
    """
    from .synthetic import (
        default_local_probes_dir,
        generate_bundle,
        publish_bundle,
        write_local_bundle,
    )

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        bundle = generate_bundle(qual_id, registry=registry)
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(f"error: qual synthetic failed: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    if not skip_publish:
        try:
            publish_bundle(bundle, registry=registry, allow_overwrite=allow_overwrite)
        except Exception as e:
            typer.secho(
                f"error: probe bundle publish failed: {e}",
                fg=typer.colors.RED, err=True,
            )
            raise typer.Exit(code=2)

    written_path: Optional[Path] = None
    if not skip_local:
        written_path = write_local_bundle(bundle, local_path=local_path)

    if format == OutputFormat.JSON:
        payload = bundle.manifest.model_dump(mode="json")
        payload["published_to_registry"] = not skip_publish
        payload["local_path"] = str(written_path) if written_path else None
        typer.echo(json.dumps(payload, indent=2, default=str))
    else:
        _print_synthetic_table(bundle, written_path=written_path, published=not skip_publish)


# --- qual probes sub-app ----------------------------------------------------


probes_app = typer.Typer(
    name="probes",
    help=(
        "Operate on the dag-tools-probes code location and its probe runs "
        "(Q5c). Operators deploy `dag_tools.probes_location.definitions` "
        "to the test deployment and point DAGTOOLS_PROBES_DIR at the "
        "bundle that `qual synthetic` produced; this sub-app launches "
        "each probe through the deployment and persists per-probe runs."
    ),
    no_args_is_help=True,
)
qual_app.add_typer(probes_app)


@probes_app.command("run")
def qual_probes_run(
    ctx: typer.Context,
    qual_id: str = typer.Option(..., "--id", help="Qualification identifier."),
    side: str = typer.Option(
        ..., "--side",
        help="Which side to run probes for: 'baseline' or 'candidate'.",
    ),
    retry_failed: bool = typer.Option(
        False, "--retry-failed",
        help="Re-launch probes currently in FAILED state.",
    ),
    only_class: Optional[str] = typer.Option(
        None, "--only-class",
        help="Restrict the run to one equivalence class (12-char hash).",
    ),
    poll_interval: float = typer.Option(
        5.0, "--poll-interval",
        help="Seconds between run-status polls.",
    ),
    poll_timeout: float = typer.Option(
        1800.0, "--poll-timeout",
        help="Per-probe poll timeout in seconds.",
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Q5c: launch each generated probe through the test deployment's
    dag-tools-probes location, poll to completion, persist per-probe
    RunRecords, mirror state for resumability."""
    if side not in ("baseline", "candidate"):
        typer.secho(
            f"error: --side must be 'baseline' or 'candidate', got {side!r}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    from .probes import run_probes_side

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        outcome = run_probes_side(
            qual_id=qual_id, side=side, registry=registry,
            poll_interval_seconds=poll_interval,
            poll_timeout_seconds=poll_timeout,
            retry_failed=retry_failed,
            only_class=only_class,
        )
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(
            f"error: qual probes run failed: {e}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    if format == OutputFormat.JSON:
        typer.echo(outcome.summary.model_dump_json(indent=2))
    else:
        _print_probes_run_table(outcome)

    if outcome.summary.failed or outcome.summary.launched or outcome.summary.pending:
        raise typer.Exit(code=2)


@probes_app.command("status")
def qual_probes_status(
    ctx: typer.Context,
    qual_id: str = typer.Option(..., "--id", help="Qualification identifier."),
    exit_nonzero_on_gap: bool = typer.Option(
        False, "--exit-nonzero-on-gap/--no-exit-nonzero-on-gap",
        help=(
            "When true, exit code 2 if the dag-tools-probes location is "
            "not fully loaded (any missing or partially loaded probes, "
            "or the location itself is absent/erroring). Useful for "
            "operator scripts that gate the next step on a clean deploy."
        ),
    ),
    format: OutputFormat = typer.Option(OutputFormat.JSON, "--format"),
) -> None:
    """Q5d: cross-reference the probe manifest against the test
    deployment's dag-tools-probes location.

    Reports per probe: fully loaded vs partially loaded vs missing; and
    flags unexpected probe-shaped asset keys present in the location
    but absent from the current manifest (usually stale files)."""
    from .probes import check_probes_status

    settings: CliSettings = ctx.obj
    registry = settings.registry()

    try:
        report = check_probes_status(qual_id, registry=registry)
    except FileNotFoundError as e:
        typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    except Exception as e:
        typer.secho(
            f"error: qual probes status failed: {e}",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    if format == OutputFormat.JSON:
        typer.echo(report.model_dump_json(indent=2))
    else:
        _print_probes_status_table(report)

    if exit_nonzero_on_gap and not report.all_loaded:
        raise typer.Exit(code=2)


def _print_probes_status_table(report) -> None:
    typer.echo(
        f"qual probes status: {report.qual_id}  location={report.location_name}  "
        f"status={report.location_load_status}"
    )
    if report.location_error:
        typer.echo(f"  location error: {report.location_error}")
    typer.echo(
        f"  expected={report.expected_class_count}  "
        f"fully_loaded={report.fully_loaded_class_count}  "
        f"partial={len(report.partially_loaded)}  "
        f"missing={len(report.missing_class_hashes)}  "
        f"unexpected={len(report.unexpected_probe_asset_keys)}"
    )
    for ch in report.missing_class_hashes:
        typer.echo(f"  MISSING:    {ch}")
    for c in report.partially_loaded:
        bits = []
        if not c.upstream_loaded:
            bits.append("upstream missing")
        if not c.downstream_loaded:
            bits.append("downstream missing")
        typer.echo(f"  PARTIAL:    {c.class_hash}  ({', '.join(bits)})")
    if report.expected_roundtrip_count:
        typer.echo(
            f"  roundtrip: expected={report.expected_roundtrip_count}  "
            f"missing={len(report.roundtrip_missing_class_hashes)}"
        )
    for ch in report.roundtrip_missing_class_hashes:
        typer.echo(f"  MISSING (roundtrip): {ch}")
    for ak in report.unexpected_probe_asset_keys:
        typer.echo(f"  UNEXPECTED: {'/'.join(ak)}")


def _print_probes_run_table(outcome) -> None:
    s = outcome.summary
    typer.echo(
        f"qual probes run: {s.qual_id} side={s.side}  "
        f"total={s.probe_total}  passed={s.passed}  failed={s.failed}  "
        f"launched={s.launched}  pending={s.pending}  skipped={s.skipped}"
    )
    for probe in outcome.state.probes.values():
        status = probe.status.value if hasattr(probe.status, "value") else str(probe.status)
        typer.echo(
            f"  [{status:9s}] {probe.class_hash}  {probe.module_name}  "
            f"run={probe.run_id or '-'}"
        )


def _print_synthetic_table(bundle, *, written_path: Optional[Path], published: bool) -> None:
    m = bundle.manifest
    typer.echo(
        f"qual synthetic: {m.qual_id}  synthetic_classes={m.synthetic_class_count}  "
        f"probes={len(m.probes)}  skipped={len(m.skipped_class_hashes)}"
    )
    if published:
        typer.echo(f"  published to registry")
    if written_path is not None:
        typer.echo(f"  local: {written_path}")
    for p in m.probes:
        notes_str = f" ({len(p.notes)} note(s))" if p.notes else ""
        typer.echo(
            f"  - {p.class_hash}  {p.module_name}  "
            f"io_manager={p.io_manager_class or '(none)'}{notes_str}"
        )
    for ch in m.skipped_class_hashes:
        typer.echo(f"  SKIPPED: {ch}")
    typer.echo(
        f"  round-trip probes={len(m.roundtrip_probes)}  "
        f"not_applicable={len(m.roundtrip_not_applicable)}"
    )
    for rp in m.roundtrip_probes:
        typer.echo(
            f"  - {rp.class_hash}  {rp.module_name}  "
            f"io_manager={rp.io_manager_class or '(none)'}"
        )
    for na in m.roundtrip_not_applicable:
        typer.echo(f"  NOT APPLICABLE: {na.class_hash}  {na.reason}")


# ---------------------------------------------------------------------------
# dlt — the local dev loop
# ---------------------------------------------------------------------------

dlt_app = typer.Typer(
    name="dlt",
    help=(
        "Run a dlt pipeline from its defs.yaml WITHOUT loading a Dagster "
        "code location. The expensive thing is not Dagster itself -- it is "
        "loading your definitions module, which pulls every component in "
        "the location, takes 90-180s, and fails entirely if any one of "
        "them fails to import. This reads the YAML for one pipeline and "
        "builds that pipeline."
    ),
    no_args_is_help=True,
)
app.add_typer(dlt_app)

# `dagtools audit ...` lives in dag_tools.audit, which imports neither
# this package nor Dagster. Registered here because this is where the
# console script points; the two lines are the whole coupling.
from dag_tools.audit.cli import audit_app  # noqa: E402

app.add_typer(audit_app)

# `dagtools datahub ...` lives in dag_tools.datahub_audit: read-only GraphQL
# queries, no Dagster and no acryl-datahub import.
from dag_tools.datahub_audit.cli import datahub_app  # noqa: E402

app.add_typer(datahub_app)
from dag_tools.documents.cli import documents_app  # noqa: E402
app.add_typer(documents_app)


def _require_dlt_extra():
    """dlt and its drivers live in the orchestrator extra, not [qual].

    `[qual]` deliberately installs no dagster so it can drive any version
    over GraphQL, so a bare `pip install edgy-dag-tools[qual]` has neither
    dlt nor a source driver. Saying which extra is missing beats an
    ImportError from three layers down.
    """
    try:
        import dlt  # noqa: F401
        from dag_tools.dlt_dev import build_runnables_from_defs  # noqa: F401
    except ImportError as e:
        typer.secho(
            f"`dagtools dlt` needs the orchestrator extra (dlt and a source "
            f"driver), which `[qual]` does not install: {e}\n"
            f"    pip install 'edgy-dag-tools[orchestrator]'",
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=2)


_DEFS_ROOT_OPTION = typer.Option(
    None, "--defs-root",
    help=(
        "The folder component paths are relative to, for a defs file that names "
        "another component. Default: the nearest folder named `defs` above the file."
    ),
)
_ENV_FILE_OPTION = typer.Option(
    None, "--env-file",
    help="A .env file to load first; it never overrides a variable already set. Default: ./.env if present.",
)


def _load_env_file_or_exit(env_file: Optional[str]) -> None:
    from dag_tools.dev_defs import DefsError, load_env_file

    try:
        load_env_file(env_file)
    except DefsError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(code=2)


def _report_env(defs: str, names: List[str]) -> List[str]:
    """Print set / MISSING for each name; returns the missing ones."""
    from dag_tools.dlt_dev import missing_env_vars

    missing = set(missing_env_vars(names))
    for name in names:
        state = "MISSING" if name in missing else "set"
        colour = typer.colors.RED if name in missing else typer.colors.GREEN
        typer.secho(f"  {state:8s} {name}", fg=colour)
    return [n for n in names if n in missing]


@dlt_app.command("env")
def dlt_env(
    defs: str = typer.Option(..., "--defs", help="Path to the component's defs.yaml."),
    defs_root: Optional[str] = _DEFS_ROOT_OPTION,
    env_file: Optional[str] = _ENV_FILE_OPTION,
):
    """List the environment variables this defs file needs, and which are unset.

    Derived from the file itself -- `{{ env.NAME }}`, `{{ env('NAME') }}` and
    `{env: NAME}` -- and from the connections, IO manager resources and upstream
    stage it names, so it cannot drift the way a hand-written .env.example does.
    """
    from dag_tools.dlt_dev import DefsError, all_env_vars

    _load_env_file_or_exit(env_file)
    try:
        names = all_env_vars(defs, defs_root=defs_root)
    except OSError as e:
        typer.secho(f"cannot read {defs}: {e}", fg=typer.colors.RED)
        raise typer.Exit(code=2)
    except DefsError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(code=2)

    if not names:
        typer.echo(f"{defs} references no environment variables.")
        return

    missing = _report_env(defs, names)
    if missing:
        typer.secho(
            f"\n{len(missing)} of {len(names)} unset. For a local loop you "
            f"usually want --destination <file>.duckdb, which needs no "
            f"warehouse credential -- only the SOURCE variables.",
            fg=typer.colors.YELLOW,
        )
        raise typer.Exit(code=1)


@dlt_app.command("run")
def dlt_run(
    defs: str = typer.Option(..., "--defs", help="Path to the component's defs.yaml."),
    pipeline: Optional[str] = typer.Option(
        None, "--pipeline", help="Which pipeline; required only if the file declares several.",
    ),
    destination: Optional[str] = typer.Option(
        None, "--destination",
        help=(
            "Land the data in a local DuckDB file instead of the configured "
            "destination (./dev.duckdb, duckdb:///tmp/dev.duckdb, :memory:). "
            "Reflection, hints and cursors stay exactly as configured, so "
            "the run still exercises what ships."
        ),
    ),
    limit: Optional[int] = typer.Option(
        None, "--limit", help="Row cap per table. Rows, not pages.",
    ),
    tables: Optional[str] = typer.Option(
        None, "--tables", help="Comma-separated subset of the declared sources.",
    ),
    extract_only: bool = typer.Option(
        False, "--extract-only",
        help=(
            "Extract without normalize or load: validates reflection, hints, "
            "cursors and the query adapter against the real source without "
            "writing anywhere."
        ),
    ),
    refresh: bool = typer.Option(
        False, "--refresh",
        help=(
            "lance sources only: drop the tables and reload every row, resetting "
            "the cursor (dlt refresh=drop_resources), as the run tag "
            "dag_tools/lance_refresh=drop_resources does for the asset. Without it "
            "a run whose cursor would carry over to a renamed table is refused."
        ),
    ),
    defs_root: Optional[str] = _DEFS_ROOT_OPTION,
    env_file: Optional[str] = _ENV_FILE_OPTION,
):
    """Build and run one pipeline from its defs.yaml."""
    _require_dlt_extra()
    from dag_tools.dlt_dev import DefsError, build_runnables_from_defs

    _load_env_file_or_exit(env_file)
    if refresh and extract_only:
        typer.secho("--refresh drops destination tables; --extract-only writes nowhere. Pick one.",
                    fg=typer.colors.RED)
        raise typer.Exit(code=2)
    try:
        runnables = build_runnables_from_defs(
            defs,
            pipeline=pipeline,
            destination=destination,
            limit=limit,
            tables=[t.strip() for t in tables.split(",") if t.strip()] if tables else None,
            defs_root=defs_root,
        )
    except DefsError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(code=2)

    verb = "extract" if extract_only else "run"
    for unit in runnables:
        typer.secho(
            f"{verb}: {unit.database}.{unit.schema} -> {unit.dest_schema} "
            f"({len(unit.tables)} table(s))",
            fg=typer.colors.BLUE,
        )
        info = unit.extract() if extract_only else unit.run(refresh=refresh)
        typer.echo(str(info))


# ---------------------------------------------------------------------------
# dbt — the native CLI, with the variables the component derives
# ---------------------------------------------------------------------------

dbt_app = typer.Typer(
    name="dbt",
    help=(
        "Run the native dbt CLI for a CustomDbtProjectComponent's defs.yaml, with "
        "the variables the component derives (profile_env, and a connection or "
        "io_manager reference) set for dbt only. Replaces hand-kept DBT_* lines in .env."
    ),
    no_args_is_help=True,
)
app.add_typer(dbt_app)


def _require_dbt_extra() -> None:
    """dagster-dbt and dbt live in the orchestrator extra, not [qual]."""
    try:
        import dagster_dbt  # noqa: F401
        from dag_tools.dbt_dev import dbt_environment  # noqa: F401
    except ImportError as e:
        typer.secho(
            f"`dagtools dbt` needs the orchestrator extra (dagster-dbt and dbt), "
            f"which `[qual]` does not install: {e}\n"
            f"    pip install 'edgy-dag-tools[orchestrator]'",
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=2)


@dbt_app.command("env")
def dbt_env(
    defs: str = typer.Option(..., "--defs", help="Path to the dbt component's defs.yaml."),
    defs_root: Optional[str] = _DEFS_ROOT_OPTION,
    env_file: Optional[str] = _ENV_FILE_OPTION,
):
    """List the environment variables this dbt component needs, and which are unset.

    The `{env: NAME}` entries of `profile_env` and of the connection or IO manager
    resource it names.
    """
    _require_dbt_extra()
    from dag_tools.dbt_dev import dbt_env_vars
    from dag_tools.dev_defs import DefsError

    _load_env_file_or_exit(env_file)
    try:
        names = dbt_env_vars(defs, defs_root)
    except OSError as e:
        typer.secho(f"cannot read {defs}: {e}", fg=typer.colors.RED)
        raise typer.Exit(code=2)
    except DefsError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(code=2)

    if not names:
        typer.echo(f"{defs} references no environment variables.")
        return
    missing = _report_env(defs, names)
    if missing:
        typer.secho(f"\n{len(missing)} of {len(names)} unset.", fg=typer.colors.YELLOW)
        raise typer.Exit(code=1)


@dbt_app.command(
    "run", context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
)
def dbt_run(
    ctx: typer.Context,
    defs: str = typer.Option(..., "--defs", help="Path to the dbt component's defs.yaml."),
    defs_root: Optional[str] = _DEFS_ROOT_OPTION,
    env_file: Optional[str] = _ENV_FILE_OPTION,
):
    """Run `dbt <args>` for the project the defs.yaml names: `dagtools dbt run --defs X -- build`."""
    _require_dbt_extra()
    from dag_tools.dbt_dev import run_dbt
    from dag_tools.dev_defs import DefsError

    _load_env_file_or_exit(env_file)
    try:
        code = run_dbt(defs, list(ctx.args), defs_root)
    except OSError as e:
        typer.secho(f"cannot read {defs}: {e}", fg=typer.colors.RED)
        raise typer.Exit(code=2)
    except DefsError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(code=2)
    raise typer.Exit(code=code)


if __name__ == "__main__":
    app()
