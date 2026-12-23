"""Source-kind seam for the dlt asset factory.

``source_config.type`` selects a :class:`SourceKind`, which supplies the four
hooks the factory varies on: ``validate`` (at load), ``prepare_units``,
``build_source`` and ``extra_defs``. Only :data:`LEGACY` ships here; it
delegates to the existing ``_prepare_units`` / ``build_dlt_source``, which
stay where they are (downstream repos import them).

Resolution never fails an existing YAML: ``type`` was never read, so a value
that is missing, a legacy alias, or simply unknown resolves to LEGACY. The one
refusal is an unregistered value that is a near miss of a registered
non-legacy kind, which would otherwise fall into the SQL path and fail later
on a missing credential, naming the wrong problem.
"""
import difflib
import logging
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Set

logger = logging.getLogger(__name__)

#: ``type`` values the repo's own YAML and tests already use; they select LEGACY
#: silently and are never candidates for the near-miss check.
LEGACY_ALIASES: FrozenSet[str] = frozenset({"sql_database", "postgres", "duckdb"})

_NEAR_MISS_CUTOFF = 0.8


def _run_scope(context: Any, pipeline: Any) -> Any:
    """The dlt source the asset runs and, for a subset run, the resource names selected."""
    from dagster_dlt.constants import META_KEY_SOURCE, META_KEY_TRANSLATOR
    from dagster_dlt.translator import DltResourceTranslatorData

    metadata = next(iter(context.assets_def.metadata_by_key.values()))
    source = metadata[META_KEY_SOURCE]
    if not context.is_subset:
        return source, None
    translator = metadata[META_KEY_TRANSLATOR]
    names = [
        name for name, resource in source.selected_resources.items()
        if translator.get_asset_spec(
            DltResourceTranslatorData(resource=resource, pipeline=pipeline)
        ).key in context.selected_asset_keys
    ]
    return source, names


class SourceKind:
    """Interface for one kind of dlt source. Subclass and register."""

    #: Whether the translator stamps the eager automation condition on this kind's assets.
    #: A kind whose upstream is partitioned (one materialization per bundle) must not.
    eager_automation: bool = True

    #: Names this kind in a refusal of ``row_filters`` / ``query_callback``; ``None`` keeps
    #: the generic wording.
    sql_refusal_label: Optional[str] = None

    #: Whether the pipeline key ``include_blobs`` means something to this kind.
    accepts_include_blobs: bool = False

    #: Whether the table keys ``transport``, ``window_days`` and ``horizon_days`` mean
    #: something to this kind.
    accepts_bulk_keys: bool = False

    #: Said in the refusal of ``row_filters`` / ``query_callback``, in place of "it builds no
    #: SQL query to filter", for a kind that builds SQL it does not let a filter reach.
    sql_refusal_note: Optional[str] = None

    def validate(self, source_config: Dict[str, Any]) -> None:
        """Called at load, before units are prepared. Raise to fail the load."""

    def prepare_units(
        self,
        sources,
        source_config: Dict[str, Any],
        dest_config: Dict[str, Any],
        config: Any,
        staging: Optional[Any] = None,
        staging_config: Optional[Dict[str, Any]] = None,
        destination_override: Optional[Any] = None,
    ):
        """Same contract as ``_prepare_units``: ``(specs, units)``."""
        raise NotImplementedError

    def build_source(
        self,
        base: Dict[str, Any],
        database: str,
        schema: str,
        query_callback: Optional[Callable],
        config: Any,
        dest_driver: str,
        defer_table_reflect: bool = True,
    ):
        """Same contract as ``build_dlt_source``."""
        raise NotImplementedError

    def extra_defs(
        self,
        group_name: str,
        asset_keys: List[Any],
        source_config: Dict[str, Any],
        group_config: Any,
    ) -> Dict[str, List[Any]]:
        """Extra ``jobs`` / ``schedules`` / ``sensors`` / ``asset_checks``."""
        return {}

    def validate_group(self, group_config: Any) -> None:
        """Called at load with the pipeline's ``DltAssetGroupConfig``. Raise to fail the load."""

    def execute(
        self,
        context: Any,
        dlt: Any,
        *,
        base: Dict[str, Any],
        pipeline: Any,
        config: Any,
        run_kwargs: Dict[str, Any],
    ):
        """The body of the generated asset: yield its events.

        The default is exactly the legacy body, one ``dlt.run``. A kind that must
        choose its source at RUN time (from a run tag, or from what the destination
        already holds) overrides this. The kind is a registry singleton shared by
        every pipeline: keep no per-pipeline state on it; everything arrives here.
        """
        if getattr(config, "ingest_runs", False):
            from dag_tools.asset_wrappers.ingest_runs import execute_recorded

            yield from execute_recorded(
                context, dlt, pipeline=pipeline, config=config, run_kwargs=run_kwargs
            )
            return
        settings = getattr(config, "incremental_settings", None)
        if settings:
            from dag_tools.asset_wrappers.window_load import window_run

            source, names = _run_scope(context, pipeline)
            with window_run(pipeline, source, settings, names):
                yield from dlt.run(context=context, **run_kwargs)
            return
        yield from dlt.run(context=context, **run_kwargs)

    def local_run_kwargs(
        self, *, pipeline: Any, source: Any, tables: List[str], config: Any, refresh: bool
    ) -> Dict[str, Any]:
        """Extra ``pipeline.run`` arguments for a run outside Dagster (``DltRunnable.run``).

        The dev loop's counterpart of the checks a kind makes in ``execute``, so a
        local run cannot load what the asset would refuse. ``refresh`` is the
        operator asking to drop and reload the tables; the default kind has no such
        reset, so asking for it is refused rather than ignored.
        """
        if refresh:
            raise ValueError(
                f"pipeline {getattr(config, 'name', None)!r}: refresh is defined only for "
                "the lance source kind; this pipeline's kind has no reset to run."
            )
        return {}

    def localize(self, source_config: Dict[str, Any], component_dir: Any) -> Dict[str, Any]:
        """Resolve component-relative paths in ``source_config``; the default changes nothing."""
        return source_config

    def schedule_job_name(self, group_name: str) -> Optional[str]:
        """Name of the job a ``schedule:`` should target, or None for ``<name>_job``."""
        return None


class LegacyKind(SourceKind):
    """Today's behaviour: dispatch by ``creds.drivername`` inside the originals."""

    def prepare_units(self, *args, **kwargs):
        from dag_tools.asset_wrappers import dlt_assets_parsing

        return dlt_assets_parsing._prepare_units(*args, **kwargs)

    def build_source(self, *args, **kwargs):
        from dag_tools.asset_wrappers import dlt_assets_parsing

        return dlt_assets_parsing.build_dlt_source(*args, **kwargs)


LEGACY: SourceKind = LegacyKind()

SOURCE_KINDS: Dict[str, SourceKind] = {}

_warned: Set[str] = set()


def register_source_kind(name: str, kind: SourceKind) -> None:
    """Register ``kind`` under ``name`` (an exact ``source_config.type`` value)."""
    SOURCE_KINDS[name] = kind


def resolve_source_kind(source_config: Dict[str, Any]) -> SourceKind:
    """Pick the kind for ``source_config``; see the module docstring for the rules."""
    value = (source_config or {}).get("type")
    if value is None or value in LEGACY_ALIASES:
        return LEGACY
    if value in SOURCE_KINDS:
        return SOURCE_KINDS[value]
    candidates = [n for n in SOURCE_KINDS if n not in LEGACY_ALIASES]
    if isinstance(value, str):
        close = difflib.get_close_matches(value, candidates, n=1, cutoff=_NEAR_MISS_CUTOFF)
        if close:
            raise ValueError(
                f"source_config type {value!r} is not a registered source kind but "
                f"resembles {close[0]!r}; fix the spelling."
            )
    key = str(value)
    if key not in _warned:
        _warned.add(key)
        logger.warning(
            "source_config type %r is not a registered source kind (registered: %s); "
            "falling back to drivername dispatch.",
            value, sorted(SOURCE_KINDS) or "none",
        )
    return LEGACY
