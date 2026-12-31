# Changelog

Notable changes to `edgy-dag-tools`, newest first. The import name is `dag_tools`.

This file starts at 0.11.0. **0.10.0 and earlier are not recorded here** — for those, read the
git history between the `v*` tags. Each release is a `chore(release): <version>` commit tagged
`v<version>`.

Downstream repositories depend on this library, so every entry says whether it changes an
existing signature, export or default. Where a default changed, the old behaviour and how to get
it back are named.

## 0.27.0 — 2026-12-31

Cut at `0edca0c`, the merge of #260. It carries everything merged since `v0.26.0`: #230, #232, #233, #235, #236,
#237, #239, #241, #244, #249, #250, #251, #252, #253, #254, #255, #256, #257, #258, #259 and #260.

**Who is affected:**

- **Everyone on dlt below 1.32.0** (#236). The dlt floor is now 1.32.0. **What to do:** upgrade dlt before or with this
  release. The lock records dlt 1.33.0.
- **Anyone installing the `orchestrator` extra** (#239, #241). `dagster-embedded-elt` is no longer in it, and the lock
  records dagster 1.13.31. **What to do:** a code location that imports `dagster_embedded_elt` itself must depend on it
  directly; dag-tools no longer does.
- **Postgres `SQLIOManager` users with no `schema:`** (#259, behaviour change). Loading the definitions now refuses an
  asset whose Postgres target resolves no schema, and nothing is advertised, written or minted in an implicit `public`.
  **What to do:** add `schema:` to each Postgres io manager's config, or load the definitions with this version and read
  the error, which names the asset and the line to add. A deployment that builds its own `Definitions` is checked at
  load only if it calls `check_sql_targets(defs)`; otherwise the refusal comes at the first write.
- **Domain broker deployments minting Postgres tickets** (#258, #259, behaviour change). A ticket with no `database`
  is refused (`no_database_coordinate`), and one whose scope names no schema is refused (`no_schema_coordinate`), both
  HTTP 500 before connecting. Before, they minted in the `postgres` database and the `public` schema.
- **Central gateways under `enforce` that set `GATEWAY_DELEGATES_FILE`** (#260, behaviour change). A verified service
  token may now name a person on a route where the committed delegate list has a gateway row (no `door`, or
  `door: gateway`) for that exact service and route, and the route is marked `delegate_rows_may_name`. Before, every
  such request was refused `not_a_delegate`. **What to do:** read the gateway rows of the file the setting names; those
  are the grants. With the setting unset, or the file missing or malformed, no service is a delegate, as before. The
  gateway image now installs `pyyaml`.
- **Anyone reading `SQLIOManager.physical_coordinates()` directly** (#256). It no longer returns `credentials`; its keys
  are now exactly `source_type`, `physical_uri`, `mode` (`mint-role`) and `database`, and a host's userinfo is no
  longer advertised. A ticket resolved through the broker differs only in `mode`, and in `physical_uri` where the host
  carried userinfo.
- **dlt SQL tables with a `cursor` that append** (#252, behaviour change). They are no longer replaced in full on every
  run; they append from the stored cursor. **What to do:** nothing to turn on. A table that should hold one row per key
  sets `write_disposition: merge` (see "cursor tables are no longer replaced on every run" below).
- **dlt SQL tables with `select_columns`** (#232, #233). The source SELECT is narrowed to the listed columns, and a list
  that leaves out a primary key, merge key or cursor stops the pipeline before loading.
- **Opt-in, unchanged unless set:** `lookback_days`, `cursor_cap`, `load` and `window_delete` on SQL tables (#230); the
  `snowflake_bulk` source kind (#250, #255); `table_config.<table>.clickhouse` table options, `replacing_merge_tree`
  included (#235, #257).
- **Tests and CI only, nothing shipped changes:** #237, #244, #249, #251, #253 and #254.

**Not verified by anyone:**

- Against a real ClickHouse server: the window delete in both styles, the lightweight version gate and the ClickHouse
  table options (#230, #235, #257).
- Against a real Snowflake account: the `snowflake_bulk` kind and its unload refusal (#250, #255).
- Against a real Oracle, MSSQL or Snowflake server: `lookback_days` on an Oracle DATE column, the cap, the adapter on
  the MSSQL source kind, the `select_columns` push-down and its key check (#230, #232, #233).
- The delegate reader in a running gateway image (#260): the image builds in CI, but nothing yet starts it and asks
  the seam. The chart mount of the list comes later, outside this repository.
- Image builds and the dbt-to-DataHub test: verified in CI only.


### Summary

- **Signatures:** none changed; additive optional fields only. `DltAssetGroupConfig` gains `incremental_settings`
  (default empty) and `table_specs` (default empty), and `TableSpec` gains `lookback_days`, `cursor_cap`, `load` and
  `window_delete`, then `transport`, `window_days` and `horizon_days` (all default `None`). `callback_for` gains the
  keyword `kind_note` (default `None`). `SourceKind` gains the class attributes `accepts_bulk_keys` (default `False`)
  and `sql_refusal_note` (default `None`). `TableSpec` also gains `clickhouse` (default `None`), `DltAssetGroupConfig`
  gains `clickhouse_options` (default empty) and `get_destination` gains `clickhouse_options` (default `False`).
  `ClickHouseTableOptions` gains `version` (default `None`), and its `engine` gains the value `replacing_merge_tree`.
  No existing default changed.
- **Exports:** none added to or removed from the package exports. `dlt_assets_factory` gains the module-level function
  `build_incremental_settings`, then `BULK_KEYS` and `refuse_bulk_keys`. New modules `snowflake_plan`,
  `snowflake_windows` and `sources/snowflake_bulk`; `asset_wrappers/__init__.py` imports the last so the kind registers,
  and exports no new name. `domain_broker.sql_minting` gains `MintingRefused`, `NO_DATABASE` and `NO_SCHEMA`. `dag_tools.io_managers` gains the exports
  `check_sql_targets` and `SchemaNotResolved` (see "Changed (behaviour)" below).
  New modules `clickhouse_options` and `clickhouse_destination`, not exported. New module
  `central_gateway.delegates` (`is_gateway_delegate`, `load_gateway_grants`), not exported; `central_gateway.identity`
  loses the private flag `_rail_warned`.
- **Defaults:** four behaviours changed. The gateway's default delegate seam reads the committed delegate list named by
  `GATEWAY_DELEGATES_FILE` instead of answering no for every service (see "Changed (behaviour)" below). A Postgres
  target with no schema is refused: no implicit `public` in the advertisement, the write or the minter (see "Changed
  (behaviour)" below). The domain broker refuses a Postgres ticket that names no `database`
  instead of minting in the `postgres` database (see "Changed (behaviour)" below). And a SQL table with a `cursor` that appends (set, or with no `write_disposition`) is
  no longer replaced in full on every run (see "Changed (behaviour)" below). Without the incremental keys and without a cursor a table loads as before.
- **New optional keys:** on SQL tables, `table_config.<table>.lookback_days`, `cursor_cap`, `load` and `window_delete`
  (see below); on `snowflake_bulk` tables, `transport`, `window_days` and `horizon_days`, which every other source kind
  refuses, `RestateDltSyncComponent` included. `RestateDltSyncComponent` now raises at `build_defs` for a `snowflake_bulk`
  source (naming the component, the kind and `DltPipelineComponent`); no signature or export of it changed. On SQL and
  file tables, `table_config.<table>.clickhouse` (see Added).
- **Dependencies:** the dlt floor rises from 1.23.0 to 1.32.0, and the lock moves to dlt 1.33.0.
  `dagster-embedded-elt` leaves the `orchestrator` extra, and the lock moves to dagster 1.13.31 (see Changed).

### Changed (behaviour): the gateway reads its delegate rows from the committed list

**Behaviour change.** Under `enforce`, a verified service token (`svc:`) naming a person used to be refused `not_a_delegate` always, because the delegate seam was a placeholder that answered no. The default seam, `identity.is_delegate`, now asks `delegates.is_gateway_delegate`, which reads the YAML file named by `GATEWAY_DELEGATES_FILE` on every call. It reads only the rows of `gateway_delegates:` with no `door` or with `door: gateway`; a row of another door never grants here. The service and the route must match exactly, and a route counts only if `gateway_routes.json` marks it `delegate_rows_may_name`, so a row for `assets.authorize` grants nothing on `assets.list`. An unset setting or a missing file grants nothing, at WARNING; an unreadable or malformed file grants nothing, at ERROR with the exception type and a reason code, never row content, and one bad row empties the whole file. The reader never raises.

Who is affected: a gateway under `enforce` whose `GATEWAY_DELEGATES_FILE` names a list with gateway rows. Its listed services can now name a person on the listed routes. A gateway with the setting unset behaves as before (no service is a delegate), with one WARNING in place of the old ERROR. Under `observe` nothing a caller sees changes. To check before upgrading, read the file the setting names and its rows with no `door` or `door: gateway`: those are the grants. No signature or default of an existing function changed; `identity.is_delegate` keeps its name and signature. The gateway image now installs `pyyaml`.

### Changed (behaviour): the Postgres minter refuses a ticket with no database

**Behaviour change.** The domain broker now refuses a Postgres ticket with no `database`, or a blank one, at its top level or in its scope. It answers HTTP 500 before connecting, and the body on the wire is `{"detail": {"error": "no_database_coordinate"}}`. It used to mint the role in the `postgres` database, a wrong target with no error. No signature or default of an existing function changed; one class (`MintingRefused`) and one constant (`NO_DATABASE`) were added to `dag_tools.domain_broker.sql_minting`; no package export changed.

### Changed (behaviour): cursor tables are no longer replaced on every run

**What happened.** A SQL table whose disposition resolved to `append` was switched to `replace` on every run, even with a `cursor`, because the check for a cursor never matched. The stored cursor was reset each run, so the table was read and replaced in full. This covered every table with a `cursor` whose disposition is `append`, set or by default (no `write_disposition`), and every `load: window` table. Merge tables were not affected.

**Now.** A table with a cursor keeps `append`, reads from the stored cursor and appends the new rows. A `load: window` table deletes from the window start and appends, as documented. A table with no cursor is still replaced, with or without a primary key, because append does not deduplicate on a key. The old loop also meant to leave a table with a primary key alone, but that check never matched either, so tables with a key and no cursor were already replaced and nothing changes for them.

**Upgrading a table loaded under the old behaviour.** The first run after upgrading does not read the whole table again and does not append a second copy, so no operator action is needed first. The old runs reset the stored cursor before they read, but dlt saved the newest cursor again with each load. The first run after the upgrade reads from that cursor and appends only the rows after it. On a new worker with no local state, it restores that cursor from the destination. A `load: window` table deletes and reloads only its window. This needs the stored cursor. If the pipeline or dataset was renamed, the destination's dlt state table was dropped, or restoring state from the destination is turned off, a cursor table reads in full and appends onto what it holds, which the replace used to hide. Before upgrading, check that the dataset's state table has rows for the pipeline (`SELECT pipeline_name, max(created_at) FROM <dataset>._dlt_pipeline_state GROUP BY pipeline_name`). If it has none, empty the cursor tables before the first run. Otherwise, after the run, find the copies with the query below. The fix does not refuse this case itself: a cursor table in the destination with no stored cursor is also what a first load and a heal produce on purpose.

**Duplicate risk.** A table that appends with a cursor keeps every version of a row whose cursor moves, so it can hold more than one row per key. Before, the replace hid this. If the table should hold one row per key, set `write_disposition: merge`. To check a table after upgrading: `SELECT <key>, count(*) FROM <table> GROUP BY <key> HAVING count(*) > 1`. `lookback_days` re-reads rows too, so on a table that appends without `load: window` it is now refused when the YAML loads, naming the table and the two ways out (`write_disposition: merge` with a `primary_key`, or `load: window`). `lookback_days` has not been in a release, so no released configuration is refused.

**Signatures, exports and defaults:** no signature or export changed. The load of a cursor table that appends (including one with no `write_disposition`) changed, from replaced in full to appended from the cursor. `lookback_days` on a table that appends without `load: window` is refused at load; the key is new in this release.

### Fixed

- **On dagster 1.13.30 and later, building definitions with the project-defs entry point failed with
  `'YamlDecl' object has no attribute 'path'`.** Dagster renamed the decl's `path` to `loc`. `dag_tools.project_defs`
  now reads `loc` and falls back to `path`, so older dagster still works. A location that names no file (the tree
  root) is shown by its own text instead of raising. No signature, export or default changed.

### Added: incremental settings on SQL tables

Optional per-table keys for SQL tables in `table_config`, next to `cursor`. With none of them set, behaviour is unchanged and no default changed. No existing signature or export changed. Two additions: `DltAssetGroupConfig.incremental_settings` (new field, default empty) and `build_incremental_settings` in `dlt_assets_factory`.

- `lookback_days`: re-read that many days before the stored cursor (dlt `lag`; days for a date, seconds for a datetime). A date cursor needs a whole number of days and refuses a fraction (2.0 is accepted); a datetime cursor accepts a fraction. The window start and the cap are computed on instants, the same ones dlt's own lag and "now" give, including across a daylight-saving change for `ZoneInfo` and pendulum values.
- `cursor_cap: now`: before the run, clamp the stored cursor to the time it was extracted (recorded as `extract_started_at` in the resource's state with the cursor), clearing its boundary hashes when it clamps. With no recorded time it clamps to the current time.
- `load: window`: append, then delete destination rows with cursor at or after the window start between normalize and load.
- `window_delete: mutation | lightweight`: ClickHouse only. `lightweight` needs ClickHouse 23.3 or later (release notes: https://clickhouse.com/blog/clickhouse-release-23-03) and the run fails before deleting or loading anything on an older server. From 24.5 (ClickHouse PR #62195) the delete waits according to `lightweight_deletes_sync`, so the run reads that setting too and fails before deleting or loading anything if it is 0 (1 waits for the current replica only); before 24.5 a lightweight delete always waits (before ClickHouse PR #62195, `InterpreterDeleteQuery.cpp` forces `mutations_sync = 2`), so nothing is read there.
- Refused at load, naming table and key: any of the first three without `cursor`; `load: window` with `history: scd2`; `window_delete` without `load: window` or on another destination. `lookback_days` on a cursor that is not a date or datetime fails the run naming table and column. `cursor_cap` or `lookback_days` on a table whose effective write disposition (its hint, else the pipeline's, else append) is append, without `load: window`, is refused (the cap re-reads rows at the clamped value and the look-back the rows before the stored cursor, so an append would duplicate them); merge or `load: window` is accepted. `build_incremental_settings` gained two optional parameters, `hints` and `write_disposition`, for that check; existing calls are unchanged.

Not verified by anyone against a real server: the window delete in both styles on ClickHouse, the lightweight version gate, `lookback_days` on an Oracle DATE column, the cap, and the adapter on the MSSQL source kind. Tests use a SQLite source and a DuckDB destination, and pass on dlt 1.23.0 (locked) and 1.33.0 (an unlocked install).

### Added: the `snowflake_bulk` source kind

A dlt source kind, `source_config.type: snowflake_bulk`, that reads whole Snowflake tables in cursor windows (the plain
`snowflake` type still means the SQL kind). It sets one of two transports per table with `table_config.<table>.transport`:
`arrow` (default) casts the connector's Arrow batches to one planned schema and yields them; `unload` has the warehouse
write each window as Parquet to a temporary stage, fetches the files, checks each footer against the plan and hands the
file to dlt unread, in the destination table's column order (needed where Parquet is loaded by position). `window_days`
and `horizon_days` size the windows. The cursor is kept in dlt's incremental state layout, so `lookback_days`,
`cursor_cap` and `load: window` act on it. Refused, naming pipeline, table and key: `row_filters`, `query_callback`,
`include_blobs`, `table_prefix`, `ingest_runs`, `initial_value`, `unload` with a normalizer that adds `_dlt_` columns,
an `unload` type that conflicts with the stored one, and an `unload` into a table that stores a `_dlt_` column NOT NULL
(a table first loaded through a SQL source kind, or with such a normalizer on). The last is refused before any
warehouse statement; before, the load failed after the unload. Not verified by anyone against a real Snowflake account.
Opt-in `scripts/benchmark_snowflake_bulk.py` times the two transports. Signatures, exports and defaults: nothing
existing changes; every addition is listed in the Summary above.

### Added

- **`table_config.<table>.clickhouse`: ClickHouse table options for a dlt pipeline (opt-in).** A block per table sets
  how dlt creates it on a ClickHouse destination:

  ```yaml
  table_config:
    events:
      primary_key: [id]
      clickhouse:
        engine: shared_merge_tree      # merge_tree | shared_merge_tree | replicated_merge_tree | replacing_merge_tree
        # version: updated_at          # replacing_merge_tree only; a date or timestamp column
        sort: [region, event_date, id] # ORDER BY
        partition: "toYYYYMM(event_date)"
        low_cardinality: [region, status] # text columns only
        codecs: {payload: "ZSTD(3)"}
        settings: {index_granularity: 8192}
  ```

  `low_cardinality` renders the column as `LowCardinality(String)`, or `LowCardinality(Nullable(String))` when it
  is nullable (dlt's own wrapping would give `Nullable(LowCardinality(String))`, which ClickHouse rejects). A
  pipeline with such a block gets a subclass of dlt's ClickHouse destination; a pipeline with none gets stock dlt,
  and a test compares the CREATE and ALTER SQL of the two for an unhinted schema (byte-identical). Refused at load,
  naming the pipeline, the table and the field: an unknown key in the block, an empty `sort`, `partition` or codec,
  a block on a destination that is not ClickHouse or on a source kind other than the SQL and file sources, and a
  `sort`, `low_cardinality`, `codecs` or `version` column that `select_columns` drops. Refused at run time, before
  anything is created or loaded: a named column the source table does not have, a `low_cardinality` column that is
  not text, and a `version` column that is not a date or timestamp.
  `engine: replacing_merge_tree` with `version: <column>` creates `ENGINE = ReplacingMergeTree(`<column>`)`: the
  option passes the engine to dlt and puts dlt's `dedup_sort` hint on the column. Without `version` ClickHouse keeps
  the last inserted row. `version` without that engine is refused at parse time. Refused at load: a
  `replacing_merge_tree` table whose disposition (table hint, then the pipeline's `write_disposition`, then
  `append`) is not `append`, because dlt would fall back to MergeTree with only a warning, and a SQL table with no
  cursor, which is replaced on every run; use append with a cursor, or `load: window`, which appends. `is_deleted`
  and `hard_delete` are not offered. ClickHouse 24.3 and later. **Additive only**: a new optional `TableSpec.clickhouse` field (its `engine` takes
  `replacing_merge_tree` and it has a new optional `version`, default `None`) and a new
  `DltAssetGroupConfig.clickhouse_options` field (filled from `table_config`, not a YAML key of its own), a new
  `clickhouse_options` argument on `get_destination` (default `False`), and two new modules,
  `dag_tools.asset_wrappers.clickhouse_options` and `clickhouse_destination`. No existing signature, export or
  default changed; with no block, behaviour and generated SQL are as before. Known limits:
  - The options take effect only when dlt creates a table. The engine, ORDER BY and PARTITION BY of a table that
    already exists are not changed and no ALTER is issued for them; one INFO line per such table says so. A column
    dlt adds to an existing table is created with its codec and LowCardinality wrapper; a column that already
    exists keeps its type.
  - For a file source the columns are not read before the run; a `low_cardinality` column that is not text is
    refused by the destination client when it builds the table's SQL, and a `version` column that is missing or
    of the wrong type is not checked before the run.
  - Not verified by anyone against a real ClickHouse server. Nothing here was run against one: the SQL is what
    dlt's job client generates without a connection, and the tests assert on it.

- Tests and CI only: new workflow `datahub-characterization.yml` (read-only permissions) records, per platform and on the oldest and current DataHub server, what dag-tools publishes today and what each of DataHub's own recipe settings adds beside it (`dag_tools_tests/datahub_characterization/`, recordings in `recorded/`). A difference from a recording means "changed", not "wrong". No signature, export or default changed; no URN or publication code changed.
- Tests and CI only: the DataHub characterization gains a `dbt` job. dag-tools' dbt component runs without `datahub_config` (plain `dbt build`, no ingest of its own) beside the lineage component, so the baseline is what the sensor alone publishes for dbt assets on ClickHouse; DataHub's own `dbt` recipe then runs against that project's manifest and catalog, one row per setting, each rolled back. No signature, export or default changed; no URN or publication code changed.
- Tests and CI only: the DataHub characterization gains a `clickhouse` job. ClickHouse is the only server: dag-tools writes two assets (one with a three-segment, mixed-case key) through its SQL IO manager with the `clickhousedb` protocol, the lineage component's sensor publishes, and only DataHub's ClickHouse recipe runs, one row per setting, each rolled back. The tables are created by the test, because `to_sql` cannot create a ClickHouse table. The first recordings show the two never join: dag-tools publishes the assets under `dagster` only (no `clickhouse` URN, as `clickhousedb` is not a mapped dialect), the recipe under `clickhouse`. On the compat-floor Dagster the lineage component does not load from a component.yaml (pydantic refuses a default with a `default_factory`); the new harness test skips on that error. No signature, export or default changed; no URN or publication code changed.
- Tests and docs only: `test_broker_env_gap.py` records that with `DatahubLineageComponent`'s `env:` set, the catalog's URN takes that environment while the broker's `physical_urn_for` still derives PROD (the ADR-0002 gap). The `env` row in `docs/arch/components/datahub-lineage.md` says so. No signature, export or default changed; no URN code changed.
- Tests and CI only: the DataHub characterization gains an `s3` job: SeaweedFS (not MinIO) holds two parquet folders, the dlt filesystem source loads them into ClickHouse, then dbt and the lineage sensor as in the postgres job, and DataHub's `s3` recipe runs over the same bucket row by row; the recipe venv gains the `s3` plugin. The first recordings show the two never join: dag-tools names the source `s3,<database>.<schema>/<table>` with no bucket, the recipe `s3,<bucket>/<path>`. No signature, export or default changed.

### Changed

- **`dagster-embedded-elt` is removed from the `orchestrator` extra, and the lock now records dagster 1.13.31.**
  The package has been deprecated upstream since 0.26: each of its modules only re-exports `dagster_dlt` or
  `dagster_sling` and warns on import. dag-tools never imported it. Its last release pins `dagster==1.13.1`, which
  held the lock there. `uv.lock` now moves dagster, dagit, dagster-cloud, dagster-cloud-cli, dagster-graphql,
  dagster-pipes, dagster-shared and dagster-webserver to 1.13.31, and dagster-aws, dagster-dbt and dagster-dlt to
  0.29.31, from 1.13.1 / 0.29.1. dagster-embedded-elt, dagster-sling, sling and sling-mac-arm64 leave the lock; no
  other package changed. On Python 3.10 the lock stays at dagster 1.13.29 with the 0.29.29 libraries, the last
  release that supports 3.10. What still limits it: the `datahub` extra keeps acryl-datahub and
  acryl-datahub-dagster-plugin below 1.4, and those pin sqlglot 27.27.0, while dagster-dbt 0.29.32 and later
  (dagster 1.13.32 and later) need sqlglot 29 or newer. So `.[all]` resolves dagster up to 1.13.31; raising that
  limit is a separate change. **Who must act:** anyone whose own code imports `dagster_embedded_elt` or
  `dagster_sling`, and relied on this extra to install it, must now install `dagster-dlt` or `dagster-sling`
  directly. A dependency was removed from the `orchestrator` extra; no signature, export or default changed, and
  the declared minimums are unchanged (dagster 1.12.18 via the 0.28.18 libraries; the CI compat-floor job still
  tests 1.10.19). The `_Context` test doubles in the dbt and DataHub connection tests also carry
  `component_loc`, which dagster 1.13.30 and later read.

- **The required CI jobs now install from `uv.lock`, and one non-blocking job tries the newest versions.** The
  `test` matrix, the Windows job, the dbt-to-DataHub end-to-end job and the push and pull-request runs of the dbt
  adapter extras workflow use `uv sync --locked`, so they test the locked versions and fail if the lock is stale.
  The weekly and manual runs of the adapter extras workflow, and the dagster compat-floor job, still resolve
  fresh. A new `newest` job installs the newest versions and runs the full suite with `continue-on-error`, as an
  early warning that never blocks a merge. The `_Context` test doubles in the dbt and DataHub connection tests
  now carry `load_component_at_path` and `build_defs_at_path`, which dagster 1.12 reads, so 35 tests that failed
  on the locked dagster 1.12.18 now pass at the dagster floor, the lock and the newest. CI and tests only: no
  signature, export or default changed. The workflows use `astral-sh/setup-uv`, which installs the newest uv. No
  minimum uv follows from the lock's revision 5: uv's docs say a revision change never makes an older uv error, and
  the schema version is still 1.

- **The dlt floor is now 1.32.0, and the lock is 1.33.0.** **Users on dlt below 1.32.0 must upgrade dlt**: the
  resolver refuses to install this release next to an older dlt. **A dependency floor changed**; no dag-tools
  signature, export or default changed. Evidence: dlt 1.24.0 is the first release that can create a ClickHouse
  `ReplacingMergeTree` table with a version column (release notes item #3366, `replacing_merge_tree` in
  `TTableEngineType`). From 1.24.0 through 1.33.0 dlt's release notes name no `ReplacingMergeTree` or `dedup_sort`
  fix, and the engine code in dlt's ClickHouse client and `get_dedup_sort_tuple` are unchanged across those
  releases (compared in each release's PyPI wheel). 1.32.0 is the floor because of a ClickHouse fix in its release
  notes ("derive the primary key from the sort key when no primary key hint is set", in item #4536). Before 1.32.0,
  a table with a sort key and no primary-key hint is created with `PRIMARY KEY tuple()`, and dlt's own comment says
  an explicit empty primary key overrides the index ClickHouse derives from `ORDER BY`. From 1.32.0 dlt leaves out
  the clause, so ClickHouse uses the sort key as the primary key. This matters for a `ReplacingMergeTree` table
  whose dedup is keyed on the sort key; it does not change dedup itself, which follows `ORDER BY`. The table option
  that uses the engine is `engine: replacing_merge_tree` with `version`, in the ClickHouse entry above; it takes the
  append load. Tables whose rows get updated can instead use the merge load (`write_disposition: merge` with a
  primary key) on another engine. The full suite ran on dlt 1.33.0 (the lock) and on 1.32.0 (the
  floor); nothing ran against a real ClickHouse server.

- **`SQLIOManager.physical_coordinates()` (and the factory's) no longer returns `credentials`; it returns `database` as a
  top-level coordinate, and `mode` is `mint-role` instead of `producer-credential-unprotected`.** No signature or export
  changed; no default changed (the mixin's default `mode` for other database backends is still
  `producer-credential-unprotected`). The returned ticket's keys are now exactly `source_type`, `physical_uri`, `mode`
  and `database`, and a host configured with userinfo (`user@host`) is advertised without it. These are return-value
  changes for anyone reading the ticket directly. The broker already dropped the credentials at load and keeps a
  producer's `mode`, so a resolved ticket differs only in `mode`, and in `physical_uri` where the host carried userinfo.

- **A `select_columns` that leaves out a table's primary key, merge key or incremental cursor now stops the pipeline
  at load.** The error names the pipeline, every table affected and the exact columns to add to its `select_columns`.
  The key or cursor may come from `table_config` or from `hints` (a string or a list; a dotted or JSON cursor path
  counts by its top-level column). Before, a cursor left out failed at the first run with
  `IncrementalCursorPathMissing`, and a merge key left out loaded every row with a null key, so the table collapsed
  to one row and each later run added a duplicate. Who is affected: pipelines whose `select_columns` omits one of
  those columns; they fail at load until the columns are added. That includes an append or replace table whose
  primary key is named but not selected, which loaded before. The refusal is raised while the definitions load, so
  the whole code location fails to load, not only that pipeline. Pipelines with a complete `select_columns`, and tables without one, load exactly as before.
  Tables that already hold such duplicate rows are not cleaned: a full reload repairs them, through the healing
  `missing_tables` path or by dropping the table by hand. The check runs once, where the pipeline settings are built,
  so the component, the Restate sync components, the dev loader and `dagtools dlt run` all meet it, for every source
  kind including MSSQL change tracking. A `modification_date` cursor is checked like any other, except on file sources,
  where the file lister owns it and it is skipped; that is decided where the source kind is known. No signature or export changed, and no default changed for a complete configuration. Not
  verified by anyone against a real Oracle, MSSQL or Snowflake server.
- **`select_columns` now narrows the source SELECT for SQL source kinds.** Before, every column was read and moved
  and the map after extraction dropped the unwanted ones. A query adapter now limits the SELECT list to exactly the
  `select_columns` of that table; the reflected table is left whole, so the schema dlt builds and the loaded rows are
  as before, and the map after extraction still runs. A row-filter or user query callback runs after the narrowing and
  may filter on a column that is not selected; it is called as dlt calls it, with four arguments and again with two
  when the first call itself is refused, so any callback dlt accepts still works. A name in `select_columns` the table lacks is ignored, as before; if
  none exist the query stays whole. No signature, export or default changed.
  Known limits: tables an MSSQL source loads through change tracking use their own generators that never see a query
  adapter, so they stay on the map alone; non-SQL source kinds are untouched. Tested on SQLite and DuckDB only. Not
  verified by anyone against a real Oracle, MSSQL or Snowflake
  server.
- **Behaviour change.** **A Postgres `SQLIOManager` must name its schema.** Loading the definitions refuses any asset
  whose target resolves no schema. The error names the asset and the line to add. Two things are not checked at load. A source asset read through a Postgres io manager with no schema is refused at its first read, before any query. An op's output is refused at its write with or without a schema, because this io manager writes asset outputs only, as before. Nothing is written or read in either case.
  Affected: a Postgres io manager with no `schema:` that writes an asset by a bare name, a grist ingest among them.
  Before upgrading: check that each Postgres io manager's config has `schema:`, or load the definitions with the new
  version and read the error.
  A deployment that builds its own `Definitions` is checked at load only if it calls `check_sql_targets(defs)`;
  otherwise the same refusal comes at the first write, and nothing is written.
- **Behaviour change.** **The broker refuses a Postgres ticket whose scope names no schema** (`no_schema_coordinate`,
  HTTP 500, before connecting). It no longer fills `public`.
  No existing signature changed. Exports added: `check_sql_targets` and `SchemaNotResolved`. Constant added:
  `NO_SCHEMA`. Defaults changed: no implicit `public` in the advertisement, the write or the minter.

## 0.26.0 — 2026-12-20

Cut at `d120de6`, the merge of #247. It carries everything merged since `v0.25.3`: #229, #243, #246 and #247.

**Who is affected:**

- **dlt pipelines whose sources declare a platform, with `DatahubLineageComponent`** (#246). The lineage sensor now
  publishes each dlt table's source as `<platform>,<db>.<schema>.<table>`, where it used to publish `dagster,<key>`, so
  the source joins the dataset DataHub's own source recipe ingests. **What to do:** nothing to turn on. The `dagster`
  entities already in a catalog stay there until removed. A mixed-case source table
  (`DockShifts`) is published lower-cased, so it joins the recipe's dataset only with `convert_urns_to_lowercase: true`
  in that recipe. URN names, env and platforms are otherwise unchanged.
- **Pipelines that add a `heal:` block** (#229, opt-in). They repair a destination table dropped or emptied outside
  dlt, and fail the run before loading when the check cannot be made. Pipelines without a `heal:` block are unchanged
  and nothing is queried.
- **`DatahubLineageComponent` users who want one environment in every URN** (#247, opt-in): set `env:` (for
  example `env: PROD`). Unset, every URN is as before. With `env:` set, a source that the dlt translator declares in
  `datahub.inputs` keeps the environment it was declared with (PROD), while the tables and jobs take the set one.
- **Anyone auditing a DataHub catalog** (#243): new read-only commands `dagtools datahub audit-urns` and
  `compare-urns`. Supported from DataHub 1.1.

**Not verified by anyone:**

- `heal:` against a real ClickHouse server: the existence check, the emptiness probe and the drop ran on DuckDB only.
- `heal:` through `RestateDltSyncComponent`: #229 passes the pipeline's heal exclusions (`heal_excluded`) into the
  Restate dlt sync's `DltAssetGroupConfig`. That path was not run against a live Restate.
- The declared-upstreams fix against a production catalog. It was verified in CI only: the characterization jobs
  (#244, not in this release) published the declared Postgres and SQL Server source URNs on the oldest and current
  DataHub server, and those URNs joined the recipes' datasets.

### Summary

- **Signatures:** none removed or narrowed; additive optional parameters and fields only. `asset_keys_to_dataset_urn_converter` gains an optional keyword `env` (default `None`). `DltAssetGroupConfig` gains `heal` (default `None`) and `heal_excluded` (default an empty list; the tables with `table_config.<table>.heal: false`), and `TableSpec` gains `heal` (default `None`).
- **Exports:** none removed. Added: the package `dag_tools.datahub_audit` and the command group `dagtools datahub`
  (`audit-urns`, `compare-urns`); nothing existing changed.
- **Defaults:** none changed. Without a `heal:` block nothing is checked and the destination is not queried. Without `env:` every DataHub URN is as before.
- **New optional keys:** `heal:` on a `DltPipelineComponent` pipeline, with `missing_tables` and `empty_tables`
  (both default false), and `table_config.<table>.heal` (`TableSpec.heal`, default `None`, follows the pipeline).
  `env:` on `DatahubLineageComponent` (default unset).
- **Who is affected:** pipelines WITH a `heal:` block fail the run, before loading anything, when the table check
  cannot be made (state restore, existence check or emptiness probe fails, or the destination has no SQL client).
  The error names the pipeline, the resources and the check, and says how to turn healing off. Pipelines without a
  `heal:` block are unchanged and nothing is queried.

### Fixed

- **DataHub lineage: upstreams declared on an asset's definition are now published.** The lineage sensor read
  `datahub.inputs` only from a materialization's metadata, but the dlt translator declares each source there on the
  asset's definition (with the source's real platform, through `get_datahub_metadata`). So a dlt table's source was
  published only as a `dagster`-platform dataset and never met the source recipe's dataset. The sensor now also reads
  the definition's `datahub.inputs`, and a parent whose physical URN is declared (on the definition or the
  materialization) gets no `dagster`-platform URN beside it. A parent with no declared URN keeps the `dagster`
  fallback, as before. Nothing else in publication changed: URN names, env and platforms are as before.
  **Signatures, exports, defaults:** none changed. **Who is affected:** dlt pipelines with a source platform now
  publish `<platform>,<db>.<schema>.<table>` as the table's upstream in place of `dagster,<key>`; the `dagster`
  entities already in a catalog stay there until removed. Regression: `test_datahub_declared_inputs.py`.

### Added

- A pipeline's `heal:` block repairs a destination table dropped or emptied outside dlt. dlt skips its table checks
  when the stored schema hash is unchanged, so a dropped table was not recreated and later loads failed, and an emptied
  table kept its stored cursor, so only rows after it were loaded again. With `missing_tables: true`, a resource with a
  missing table (root or nested) is dropped the dlt way (`pipeline_drop`: tables, resource state, stored schema) before
  the run and reloaded in full. With `empty_tables: true`, so is a resource whose root table is empty and which holds a
  stored cursor. Only the affected resources are touched. The check runs only when the pipeline has stored state, so a
  first run needs nothing. With healing on, a missing or emptied table is always reloaded in full, under `merge`,
  `append` and `replace` alike: the resource's tables, stored cursor and schema entries go, so dlt never recreates the
  table holding only the new rows. Without `heal`, dlt's own behaviour is unchanged.
  Fail-closed: if a check cannot be made, the run fails before loading (any write disposition). To turn healing off,
  remove the pipeline's `heal:` block, or set `table_config.<table>.heal: false`, which leaves that resource out of
  the checks and drops. `heal: false` on a table when the pipeline has no `heal:` block is refused at load.
  Each materialization carries `healed: {table: missing|empty}`. It applies to every source kind, because it runs around
  the kind's `execute`.
- **Not verified by anyone** against a real ClickHouse server: the existence check (`get_storage_tables`), the
  `EXISTS` emptiness probe and the drop were run on DuckDB only.
- **Known limits:**
  - The systemlink backfill pipeline (`<name>_backfill`) is not healed in this change; to follow in a separate change.
  - Paths that build or run a dlt pipeline without `instantiate_assets` / `DltRunnable.run` are not healed, and are
    neither wired nor refused: `dag_tools.components.otel_api_sync.component:OtelApiSyncComponent._build_extraction_assets`
    (own `dlt.pipeline` and `dlt_assets_with_io_managers`). `restate_dlt_sync.component:RestateDltSyncComponent.build_defs`
    and `restate_api_sync.component:RestateApiSyncComponent.build_defs` use `create_dlt_assets` and are covered.
    The Restate handlers build no dlt pipeline.
  - Not checked locally on the Dagster floor (1.10.19); the materialization metadata uses `MaterializeResult._replace`,
    present in 1.6.6, 1.11.3 and 1.12.18. CI's floor job settles it.
- New command `dagtools datahub audit-urns` (read-only: GraphQL queries only) and new package `dag_tools.datahub_audit`. It reports datasets one platform names several ways and lineage edges that end at stubs. No signature, export or default of existing code changed; one new CLI command group and one new package.
- `dagtools datahub compare-urns LEFT.json RIGHT.json --out FILE` compares two saved reports by logical table and by lineage edge; it connects to nothing. `audit-urns` is built for production use: output only to a new file (`--out`, required; `0o600` on POSIX), token only from `--token-env`, `--max-rps`, `--page-size` 1-500, a hard `--max-pages` limit (default 10000; reaching it is exit 2), server-side `--platform`/`--domain` scope, no telemetry, redirects refused, `http(s)://` addresses only. Lineage cut short at `--edge-count` (default 1000) exits 1, and the report lists what was skipped (`truncated_lineage`; counts `lineage_cut_short`, `upstream_edges_skipped`). Only dataset upstreams are lineage edges: a job a dataset's lineage lists as upstream is counted (`non_dataset_upstreams`), not read as a dataset. New workflow `datahub-servers.yml` (read-only permissions; nightly, and on changes to this package) runs the audit against the oldest and current DataHub server (`.github/datahub-servers.json`); supported from 1.1. No signature, export or default of existing code changed.

### Added: a fixed environment for DataHub URNs (opt-in)

- `DatahubLineageComponent` gains `env` (default unset). Set (for example `env: PROD`), every URN the lineage
  sensor builds carries that environment: datasets named from asset keys, the plugin's dagster-platform datasets,
  and jobs. The value is upper-cased and checked against DataHub's environment names when definitions load, so a
  mistyped value fails then. URNs an asset declares in `datahub.inputs` are published as declared. Names are
  built as before; only the environment changes.
- **Signatures:** `asset_keys_to_dataset_urn_converter` gains an optional keyword `env` (default `None`, meaning
  the environment comes from the key as before). **Exports:** none changed. **Defaults:** none changed; without
  `env:` every URN is as before.
- Tests: `dag_tools_tests/test_datahub_fixed_env.py`.

## 0.25.3 — 2026-12-17

Cut at `f007762`, the merge of #234. It carries everything merged since `v0.25.2`: #228, #231 and #234.

**Who is affected:**

- **Lance pipelines with an incremental cursor whose destination table names contain `__`**, which is every lance
  pipeline into Snowflake (`<database>__<schema>__<table>`). On 0.25.0 to 0.25.2 the moved-cursor check refused every
  run after a table's first load, calling the table moved. A run tagged `dag_tools/lance_refresh=drop_resources` only
  reset the table and reloaded it, and the next run was refused again. **What to do:** upgrade and rerun normally; the
  cursor carries on and nothing is reloaded. A table that really moved, for example one still in the unprefixed
  table it had before 0.25.0, is still refused, and correctly. Run it once with the tag
  `dag_tools/lance_refresh=drop_resources`, selecting that asset on its own, because the tag reloads every dataset in
  the run.
- **Processes that run a generated dlt asset more than once without reloading definitions**, on dagster-dlt 0.29 and
  later: the second run, or a subset run after a full one, failed in extract with `KeyError: 'name'`. Rerun
  normally after upgrading.
- **`CustomDbtProjectComponent` with `datahub_config`:** the DataHub token is no longer written into the recipe file,
  and the DataHub CLI now runs with its telemetry off by default. `freshness_raise_on_error: false` is new and
  opt-in.

### Summary

- **Signatures:** none changed.
- **Exports:** none added or removed.
- **Defaults:** one changed. `datahub ingest` runs with `DATAHUB_TELEMETRY_ENABLED=false` unless the variable is
  already set; set it to `true` to get the old behaviour.
- **New key:** `freshness_raise_on_error` on `CustomDbtProjectComponent` (default `true`, the old behaviour).
- **Behaviour without a changed default:** the lance moved-cursor check compares the table name dlt writes; each
  run of a generated dlt asset starts from the source's build-time schema.
- **Dependencies:** none changed.

**Not verified by anyone.**

- The lance fix was not run against Snowflake. It was tested on DuckDB, with a `table_name` containing `__` standing
  in for the Snowflake rule, and with a unit test of the check.
- The second-run fix was tested in process with Dagster's `materialize`, not in a deployed code location.
- The DataHub token and telemetry change was read from DataHub's code for how the CLI expands and masks the token;
  it was not run against a live CLI. The dbt-to-DataHub end-to-end test runs in CI only.
- The live-Restate test was not run; no change touches that code.


### Changed

- **`CustomDbtProjectComponent` runs `datahub ingest` with the CLI's telemetry off.** DataHub's CLI reports usage
  to its vendor unless told not to. From a site's network that call leaves the site, and where outbound TLS is
  intercepted it fails and retries for several seconds after every ingestion. The CLI's environment now sets
  `DATAHUB_TELEMETRY_ENABLED=false` unless that variable is already set, so an operator who wants telemetry sets
  it to `true`. **A default changed**: before, telemetry was on unless the process's environment turned it off.
  No signature or export changed. This process's own environment is not changed.

### Added

- **`freshness_raise_on_error` on `CustomDbtProjectComponent` (opt-in, default `true`).** With `datahub_config`
  set, the component runs `dbt source snapshot-freshness` before the build. dbt exits 1 when a source is past its
  `error_after`, and the run fails before anything is built. That stays the default. `freshness_raise_on_error:
  false` logs the failure as a warning and runs the build; DataHub gets whatever freshness dbt recorded. Without
  `datahub_config` there is no freshness step and the key does nothing. A new field; no existing signature,
  export or default changed.

### Fixed

- **The DataHub token is no longer written into the recipe file.** The publish step writes `recipe.yaml` into the
  dbt target directory, and the sink's token used to be in it in plain text. The recipe now holds
  `${DAG_TOOLS_DATAHUB_SINK_TOKEN}`. The token goes only into the CLI's environment, and the CLI expands it when it
  reads the recipe. DataHub's loader also registers a value it expands this way for masking in its own output
  (read from DataHub's code; not checked against a live CLI). No signature, export or default changed. The token
  is resolved as before: `datahub_config.token`, the connection, then `DATAHUB_TOKEN`.
- **A dlt pipeline run a second time in the same process no longer fails in extract with `KeyError: 'name'`.**
  The source is built once, when definitions load, and every run reuses it. dlt's extract step leaves
  `source.schema` replaced by a clone of the pipeline's schema. dagster-dlt 0.29 drops the pipeline's local state
  before each run, so the second run merged the first run's leftover schema and failed. A subset run after a full
  run failed the same way, because it clones the shared source. Each run of a generated dlt asset now starts from
  a copy of the schema the source had at build time (`restore_source_schema` in `dlt_assets_parsing`). A process
  that loads definitions afresh for every run was not affected. Seen on Dagster 1.13.1, dagster-dlt 0.29.1 and
  dlt 1.33.0; dagster-dlt 0.28 and older did not drop the local state, so the failure did not show there. No
  signature, export or default changed.
- **A lance pipeline into Snowflake is no longer refused on every run after its first.** The moved-cursor check
  (`refuse_a_moved_cursor`) compared the table dlt stored with a name normalized by
  `normalize_table_identifier`, which collapses the `__` of the Snowflake rule (`<database>__<schema>__<table>`)
  to `_`. Every table with a cursor that was already in its `__` table was reported as moved, and the error named
  a `_` table that is never written. The check now uses `normalize_tables_path`, the name dlt itself writes, so
  such a run goes ahead with its cursor. A table that really moved, for example one still under its name from
  before 0.25.0, is still refused and needs one run tagged `dag_tools/lance_refresh=drop_resources`. The
  error now names the `__` table. 0.25.0 to 0.25.2 were affected. No signature, export or default changed.

## 0.25.2 — 2026-12-14

Cut at `663be88`, the merge of #226. It carries everything merged since `v0.25.1`: #223, #224, #225 and #226.

**Who is affected:** anyone whose `CustomDbtProjectComponent` sets `io_manager_key` or `io_manager`, on every
release since 0.23.1, where every dbt run fails with "Unexpected 'None' output value"; on an older release, removing
`io_manager_key` / `io_manager` from the component avoids the error, at the cost of Python assets no longer reading
dbt models through that IO manager.

### Summary

- **Signatures:** none changed.
- **Exports:** none added or removed.
- **Defaults:** none changed.
- **Behaviour without a changed default:** a dbt model's asset spec, when the project has an IO manager, now
  declares the output type `Nothing` (metadata entry `dagster/dagster_type`). dbt runs that failed now succeed, and
  a Python asset still reads the model through the IO manager. Nothing changes for a project without one.
- **Dependencies:** none changed.
- **Repository only, not in the wheel:** a Windows job in CI, LF line endings forced by `.gitattributes`, and a
  log file from a local run removed from `examples/` with `*.log` ignored.

**Not verified by anyone.**

- A real dbt build against a warehouse with an IO manager set. The fix was tested with a parsed dbt project and
  Dagster executing the component's own assets the way dagster-dbt reports a build, into an IO manager that refuses
  `None` as Dagster's `DbIOManager` does. dbt itself did not build a model in that test, and the DataHub plugin's IO
  manager was not run. Chris tests a real build on a development destination at his site.
- The dbt-to-DataHub end-to-end test runs in CI only, and it sets no IO manager, so it does not exercise this fix.
- The suite runs on Windows in CI only; no deployment was run on Windows.

### Fixed

- **A dbt run no longer fails when the project has an IO manager.** With `io_manager_key` (or `io_manager`) set on
  `CustomDbtProjectComponent`, every dbt model failed after dbt had built it, with "Unexpected 'None' output value"
  from a SQL IO manager (Dagster's `DbIOManager` or a subclass). The key is for reading a model from a Python
  asset; dbt writes the table itself and dagster-dbt reports each model with no value. A spec with an IO manager
  and no declared type gets the type `Any`, so Dagster handed that empty value to the IO manager. Each dbt model's
  spec now declares the type `Nothing`: the IO manager is never asked to write, and a Python asset still reads the
  model through it. Present since 0.23.1. No signature, export or default changed; the spec gains the metadata
  entry `dagster/dagster_type`.

### Changed

- **The full suite now runs on Windows in CI.** `test.yml` gains a blocking job, `windows py3.12`: one Python
  version, the whole suite, and the same guard against skips caused by a missing dependency as the Linux matrix.
  It replaces the Windows run that used to be done by hand on a developer machine before a merge.
  `test_windows_ci_job.py` fails if the job is removed, made non-blocking, narrowed to part of the suite, or given
  a different skip guard. No signature, export or default changed. No dependency changed.
- **Windows checkouts now get LF for text files.** A new `.gitattributes` at the repository root sets
  `* text=auto eol=lf`, with an explicit binary rule for `*.png`. Before, a Windows clone made with
  git's default `core.autocrlf=true` got CRLF files, and the eight byte-for-byte comparisons in
  `test_systemlink_curated_sql.py` failed. An existing Windows clone keeps its CRLF files until they are checked
  out again: with a clean tree, run `git rm --cached -r -q .` and then `git reset --hard`. Nothing changes on
  Linux or macOS, and no committed file's content changed. The Windows CI job no longer sets `core.autocrlf`, so it
  tests a default clone. `test_line_endings.py` fails if a tracked binary file has no rule, or a text file is
  committed with CRLF. No signature, export or default changed.
- **A log from a local run is no longer in the repository, and `*.log` is ignored.** `examples/sql_to_sap/` held a
  log file from a local `dagster dev` run. It is removed from the tree, `.gitignore` gains `*.log`, and
  `test_no_tracked_logs.py` fails if a `.log` file is committed again. The example itself is unchanged. The file
  was never part of the wheel or sdist. No signature, export or default changed.

## 0.25.1 — 2026-12-11

Cut at `b87af2f`, the merge of #221. It carries everything merged since `v0.25.0`: #217 and #221.

### Summary

- **Signatures:** none changed.
- **Exports:** none added or removed.
- **Defaults:** none changed.
- **Behaviour without a changed default:** `DocumentTablesComponent.asset_key_prefix` now accepts `-` and `.` in the
  parts ahead of the database and schema, which used to be a load error. A prefix that loaded on 0.25.0 loads the
  same.
- **Dependencies:** the `dev` extra marks pgserver `python_version < '3.13'`. The runtime dependencies are
  unchanged.

**Not verified by anyone.**

- A Lance pipeline under a prefix with - or . in its earlier parts was run on Dagster 1.13.1 only; on Dagster below 1.12.3 that test is skipped.
- Nothing in this release ran on Snowflake or ClickHouse. The prefix change was run on DuckDB and local Lance only.
- Python 3.13 was run in CI only, not on a deployment.

### Changed

- **`DocumentTablesComponent.asset_key_prefix` accepts parts that are not identifiers ahead of the database and
  schema**, such as `[dlt, object-store, staging, <database>, <schema>]`. Before, every part had to match
  `^[A-Za-z_][A-Za-z0-9_]*$`. The last two parts (one part: the schema) still must, because they name destination
  tables. An earlier part may hold letters, digits, `_`, `-` and `.`, and may not be empty: that is the most
  Dagster loads, since a `multi_asset` turns each key into an op output name, replacing only `-` and `.` with `_`,
  and refuses anything outside `^[A-Za-z0-9_]+$`. The error now names each failing part by position and value, and
  the rule it broke. Nothing else derives a name from the prefix: jobs, the sensor, the partition set and the
  maintenance op are named from `name`, the pool from the destination. No signature, export or default changed.
- **Python 3.13 is now tested.** The classifiers have claimed 3.13, but CI's blocking matrix stopped at 3.12, because
  connectorx and restate-sdk had no 3.13 wheels. The locked versions (connectorx 0.4.6, restate-sdk 0.14.2) now ship
  them, and the matrix is 3.10 to 3.13. `test_python_floor_in_ci.py` now also fails if a classifier claims a Python
  version that no blocking job runs. The `dev` extra installs pgserver only below 3.13, because pgserver ships no
  3.13 wheel; on 3.13 the two Postgres write-then-read tests skip and say why. Dependencies: `dev` marks pgserver
  `python_version < '3.13'`. No signature, export or default changed.
- **On Python 3.13, a private CA must carry the usual key extensions.** Python 3.13's default TLS context sets
  `VERIFY_X509_STRICT`. It rejects a CA without KeyUsage or a Subject Key Identifier, and a server certificate
  without an Authority Key Identifier. This affects every Python client, not only dag-tools: a bundle given through
  the chart's CA settings or `REQUESTS_CA_BUNDLE` that works on 3.12 can fail on 3.13 with `CERTIFICATE_VERIFY_FAILED`.
  The test CA in `test_chart_ca_certs.py` now carries these extensions. No signature, export or default changed.

## 0.25.0 — 2026-12-10

Cut at `a6b47de`, the merge of #219. It carries everything merged since `v0.24.0`: #215, #216 and #219. #216 is a
design note only.

### Upgrading

- **Lance pipelines on Snowflake rename their tables** to `<database>__<schema>__<table>` (were `<table>`), as SQL
  pipelines already write. Their asset keys change with them. dlt does not move data, and the old tables stay in place.
- **The first run of a renamed table that has an incremental cursor is refused** before it writes anything. The
  cursor would carry over to the new table and its history would be missed.
- **One run tagged `dag_tools/lance_refresh=drop_resources` resets it.** It drops the tables of every dataset in the
  run, resets their cursors and reloads every row. Locally, `dagtools dlt run --refresh` does the same. A table with
  no cursor is not refused; it reloads into the new table, and you drop the old one once nothing reads it. The README's
  "Reading Lance datasets" has the steps.
- **SystemLink is the exception to the naming rule.** The SystemLink Test Monitor source kind names its tables
  `<table_prefix><resource>` on every destination, as before. Nothing of it is renamed.
- A lance pipeline with `upstream` takes its database and schema from its `asset_key_prefix`. A one-part prefix with
  two-part upstream keys now fails the load unless `source_config.database` is set (see Changed).
- `dest_config.staging` now names dlt's staging dataset instead of reaching the driver. On a drivername the dlt
  component does not build, the key now fails the load (see Changed).

### Summary

- **Signatures:** all additive; existing calls are unchanged.
  - `get_destination` gains the keyword `config_name`.
  - `SourceKind.local_run_kwargs` is new.
  - `DltRunnable` gains the fields `kind` and `config`, and `run(refresh=False)`.
  - `rejects_schema()` gains an optional `doc`.
- **Fields:** `DiscoveryBlock.min_bundle_bytes` and `BundleStats.lineage_columns_unmatched` are new.
- **Exports:** seven are new and none is removed.
  - `destination_table_name` and `apply_destination_naming` in `dag_tools.asset_wrappers.dlt_assets_factory`
  - `staging_dataset_layout`, `STAGING_KEY` and `STAGING_LAYOUT` in `dag_tools.asset_wrappers.dlt_assets_parsing`
  - `lineage_values_for` in `dag_tools.documents.engine`
  - `REJECTS_COLUMNS` in `dag_tools.documents.mapping`
- **Defaults:** one changed. With `upstream`, a one-part `asset_key_prefix` gave the placeholder database `lance`; it
  is now a load error unless `source_config.database` is set. The new keys default to doing nothing
  (`discovery.min_bundle_bytes: 0`, `lineage.columns` empty).
- **Behaviour without a changed default:** the Snowflake table names and the refused first run above, and
  `dest_config.staging` above.

**Not verified by anyone.**

- The Lance source loading to Snowflake was run at one site on 0.24.0. The new table names on Snowflake and ClickHouse, and the staging change on a real warehouse, come from the code, not from a run.
- The moved-cursor refusal, the tagged reset run and `dagtools dlt run --refresh` were run on DuckDB only.
- The 0.24.0 list still stands, except that one site has now loaded the Lance source to Snowflake.

### Added

- New key `discovery.min_bundle_bytes` on `DocumentTablesComponent`. The discovery sensor does not request a bundle
  whose listed size is below it (an empty zip is 22 bytes; a placeholder or a local file still being copied may list
  as zero bytes). Such a bundle gets no partition, so it is listed again each tick and discovered once it reaches the
  floor; a bundle of unknown size is never skipped, and a partition launched by hand still ingests. The tick message
  and the skip reason both count the bundles left out. Default 0, so no default changed; `DiscoveryBlock` gains a
  field; no signature or export changed.
- `lineage.columns` in a document mapping: columns derived from the bundle's name or key (`from`, `regex`, optional
  scalar `type`), added to every table, member tables and `_rejects` included. The value is the named group `value`,
  else group 1, else the whole match. No match (or a value that does not coerce) is null, and the bundle's `_rejects`
  materialization lists those columns once as `lineage_columns_unmatched`. A name that collides with a system,
  `_rejects` or mapped column fails the load. **Declaring, removing or retyping one is a schema change**: a
  destination that already holds the tables refuses the run with `SchemaMismatch`. Default empty, so no default or
  schema changed. New exports: `lineage_values_for` (`dag_tools.documents.engine`) and `REJECTS_COLUMNS`
  (`dag_tools.documents.mapping`). New field `BundleStats.lineage_columns_unmatched`. `rejects_schema()` gains an
  optional `doc` argument; existing calls are unchanged.
- `DocumentTablesComponent` records each table's origin as metadata, `origin/database` and `origin/schema` (the last
  two parts of `asset_key_prefix`, lower-cased; no database with a one-part prefix), on the asset definition and on
  each materialization. Metadata only; no signature, export or default changed.
- New exports `destination_table_name` and `apply_destination_naming` in `dag_tools.asset_wrappers.dlt_assets_factory`:
  the destination naming rule the SQL kind applied inline, now applied by the SQL and lance kinds.
- New run tag `dag_tools/lance_refresh=drop_resources` for lance pipelines. A run that carries it passes
  `refresh="drop_resources"` to dlt: the tables of every dataset in the run are dropped, their cursors reset, and
  every row is reloaded. Any other value fails the run. No signature or default changed.
- `dagtools dlt run --refresh`: the same reset for the local dev loop. Refused with `--extract-only` and on a
  pipeline whose source kind is not lance. New method `SourceKind.local_run_kwargs(pipeline=, source=, tables=,
  config=, refresh=)` returns the extra `pipeline.run` keyword arguments for a local run (the lance kind makes the
  moved-cursor check there). `DltRunnable` gains the fields `kind` and `config` (default `None`) and
  `run(refresh=False, **kwargs)`; explicit keyword arguments still win. Signatures extended, existing calls unchanged;
  no export or default changed.

### Changed

- **Lance pipelines on Snowflake write `<database>__<schema>__<table>`, as SQL pipelines do. This renames their
  tables**: before, they wrote `<table>`. The asset keys change with them (`dlt/<db>/<schema>/<database>__<schema>__<table>`).
  dlt leaves the old tables in place. Other destinations keep their names. A table with an incremental cursor would
  keep that cursor under the new name and miss its history, so such a run is now refused before it writes
  (`... now loads into ..., but dlt loaded it into [...] and its cursor ... would carry over`); reset with one run
  tagged `dag_tools/lance_refresh=drop_resources`. A table without a cursor reloads; drop the old table yourself. The
  README's "Reading Lance datasets" has the steps. `dagtools dlt run` makes the same check; its reset is the new
  `--refresh` option.
- **A lance pipeline with `upstream` takes its database and schema from the last two parts of the component's
  `asset_key_prefix`.** Before, a two-part key got the placeholder database `lance`. Now an upstream whose keys have
  two parts fails the load, naming both fixes (a two-part prefix, or `source_config.database`), unless
  `source_config.database` is set. A component with the default `asset_key_prefix` (`[<name>]`) read through
  `upstream` therefore needs one of them. `source_config.database` and `source_config.schema` still override. A
  two-part key from `source_keys` without `upstream` keeps the placeholder. No signature or export changed; the
  default for an upstream with a one-part prefix went from the placeholder to a load error.
- Every lance run now asks dlt to sync its state and schema from the destination before loading
  (`pipeline.sync_destination()`), to make the check above on a fresh working directory too.
- The depot example's component sets `asset_key_prefix: [depot, documents]`; its assets are now
  `depot/documents/<table>` (were `document_tables_example/<table>`).

- `dest_config.staging` names dlt's staging dataset for merge loads again. It had become a driver connection parameter
  (a URL query parameter on Snowflake and Postgres), so a merge load staged in dlt's default `<dataset>_staging` and
  issued CREATE SCHEMA for it, which fails on an account that may not create schemas. `staging: X` now sets dlt's
  `staging_dataset_name_layout` to X on every destination the dlt component builds (snowflake, postgresql, clickhouse,
  databricks, filesystem), and on `staging_config` the same way; `%s` in the value is replaced with the dataset name.
  `staging` is no longer sent to the driver. On any other drivername the key now fails the code location's load,
  naming the key, where before it was dropped. If `dest_config.destination.staging_dataset_name_layout` is also
  written, the two must be equal; different values fail the load, naming both keys. A `credentials.staging` attribute
  set by a caller of `get_destination` follows the same rule; it used to lose silently to the explicit key. A fixed
  name is shared by every pipeline that uses it: same-named tables share one staging table, and a merge fails when
  their column types differ or when two such pipelines run at once (README, "The staging dataset for merge loads").
  A pipeline without the key is unchanged.
  - **Signatures:** `get_destination` gains the keyword `config_name` (default `"dest_config"`), used only in error
    messages; existing calls are unchanged.
  - **Exports:** `staging_dataset_layout`, `STAGING_KEY` and `STAGING_LAYOUT` are new in
    `dag_tools.asset_wrappers.dlt_assets_parsing`; none is removed.
  - **Defaults:** none changed. With no `staging` key, dlt's own `<dataset>_staging` still applies.
  - **Not verified by anyone:** a merge load on a real Snowflake (or any destination other than DuckDB) with
    `staging` set. The Snowflake behaviour is shown on dlt's resolved client configuration and connection URL; the
    load itself was run only on DuckDB.

## 0.24.0 — 2026-12-08

Cut at `b094afd`, the merge of #214. It carries everything merged since `v0.23.1`: #209, #210, #211 and #214.

- **Signatures:** three gain an argument, all additive; existing calls are unchanged.
  - `callback_for` gains `kind_label`.
  - `CustomDagsterDltTranslator.__init__` gains `automation` (default `True`).
  - `LanceWriter.maintain` gains the keyword `index_columns`.
- **Exports:** four are new and none is removed.
  - `ensure_scalar_index` in `dag_tools.documents.lance_writer`
  - `INGESTED_AT_COLUMN` in `dag_tools.documents.mapping`
  - `resolve_destination` in `dag_tools.components.document_tables`
  - `parse_iso_datetime` in `dag_tools.utils.isotime`
- **Defaults:** no default of an existing export changed. The new `lance` source kind departs from dlt's default in one
  case: with an `upstream`, an incremental on the writer's stamp column defaults to `range_start: open` (see Added).
- **Dependencies:**
  - pylance moves to a new `lance` extra and is pinned to `>=14.0.3,<16` (was `>=0.20`). `documents` pulls that extra
    in. An environment with pylance outside that range no longer resolves; pin `edgy-dag-tools` below 0.24 to keep it.
  - `dev` gains `tomli` below Python 3.11.
- **Python:** 3.10, 3.11 and 3.12 are all tested now. 3.10 was declared before but never run in CI.

**Not verified by anyone.**

- Any dlt destination other than DuckDB. Whole-bundle replacement and nested columns on a real warehouse come from reading dlt's code, not from a run.
- Lance datasets on object storage as a dlt *source*.
- Pool enforcement on a real instance for the shared read/write pool.
- Concurrent Lance commits on an S3-compatible store. Keep `write_concurrency: 1`.

### Added

- A `lance` dlt source kind: `source_config: {type: lance, upstream: {component: ...}}` (or `uri`) reads
  `<table>.lance` datasets, such as those a `DocumentTablesComponent` writes, as Arrow batches. Cursors are pushed into
  the scanner filter; blob columns load only through the new pipeline key `include_blobs`; `lance/version` and
  `lance/rows_read` go on each materialization, plus `lance/cursor_index` (`used`, `not used` or `unknown`) when a cursor
  filter was pushed down. Lance assets carry no automation condition. New `DocumentTablesComponent` key
  `maintenance.index_columns` (default empty, no default changed): extra columns to keep a BTREE index on; the maintenance
  summary gains `<column>_index`. New export `ensure_scalar_index` in `dag_tools.documents.lance_writer`
  (`ensure_bundle_index` unchanged); `LanceWriter.maintain` gains keyword `index_columns` (signature change, additive).
  A pipeline reading a cursor from an upstream that does not index the cursor column, or has no `maintenance.cron`,
  logs a WARNING at load. **Default changed relative to dlt, for this one case:** with an `upstream`, an incremental on
  the writer's stamp column (`ingested_at`) defaults to `range_start: open`, and an explicit `closed` there is a new load
  refusal (a ValueError naming the pipeline and `hints.<table>.incremental.range_start`). A `table_config.<table>.cursor`
  on the stamp gets the same `open` default (it cannot spell `closed`); a standalone lance source and any
  other cursor column keep dlt's `closed`. New export `INGESTED_AT_COLUMN` in `dag_tools.documents.mapping`; no signature
  change. The shipped example indexes `ingested_at` and has a daily, STOPPED maintenance schedule.
  Changed signatures and exports: `callback_for` gained `kind_label`; `CustomDagsterDltTranslator.__init__` gained
  `automation` (default `True`); `DltAssetGroupConfig` gained `include_blobs` (default empty); `SourceKind` gained
  `eager_automation` (default `True`), `sql_refusal_label` and `accepts_include_blobs` (default `False`);
  `resolve_destination` is a new export of `dag_tools.components.document_tables`; `_units_from_mapping` is a new
  private helper in `dlt_assets_parsing`. No existing default changed; every existing caller behaves as before.

### Changed

- **Python 3.10 is now tested, not only declared.** `requires-python` has said `>=3.10` all along, but CI's blocking
  matrix started at 3.11, and three tests that read `pyproject.toml` with `tomllib` failed on 3.10 unseen. The blocking
  matrix is now 3.10, 3.11 and 3.12; those tests fall back to `tomli` (a new `dev` dependency below 3.11). The first 3.10
  run found one library fault, listed under Fixed.
- **pylance has its own extra, `lance`, pinned to `>=14.0.3,<16`** (was `>=0.20` inside `documents`). `lance`
  holds pylance and pyarrow, which is all that reading Lance datasets needs; `documents` now pulls it in as
  `edgy-dag-tools[lance]`, so `pip install "edgy-dag-tools[documents]"` installs what it did before. The 3.10 CI entry
  installs exactly 14.0.3, so the floor is tested; 15.0.0 is the newest tested. An environment holding pylance older
  than 14.0.3, or 16 and later, no longer resolves with either extra: pin `edgy-dag-tools` below 0.24 to keep it.
  `test_python_floor_in_ci.py` fails if the floors in `pyproject.toml` and the CI matrix drift apart. A `type: lance`
  source loaded without pylance fails naming `edgy-dag-tools[lance]`.
- The two entries above change no signature or export. The new `lance` extra is an addition; the only default-like
  change is the pylance range above.

### Cleanup

- Cleanup. No signature, export or default changed.

### Fixed

- **On Python 3.10, an ISO timestamp ending in `Z` was refused** in a contract mapping's timestamp column, its
  ordering literals, and a dlt pipeline's `row_filters` literal. Python 3.11's `datetime.fromisoformat` accepts the `Z`;
  3.10's does not, and CI had never run 3.10. All four parses now go through `dag_tools.utils.isotime.parse_iso_datetime`,
  which reads a trailing `Z` as UTC on every Python. Behaviour on 3.11+ is unchanged. One new module; no existing
  signature, export or default changed.
- A written-out `filesystem` login with no AWS or Azure keys raised `TypeError: Cannot instantiate typing.Union`
  (dlt's `FileSystemCredentials` is a Union, not a class). A local path (`file://` or plain) now loads with no
  credentials: the destination and the `filesystem` source get `credentials=None`. No signature, export or default
  changed; the AWS and Azure paths are untouched.

## 0.23.1 — 2026-12-05

Cut at `8942746`, the merge of #207. It carries everything merged since `v0.23.0`: #206, #205 and #207.

- **Signatures and exports:** none changed. `CustomDbtProjectComponent` gains one optional attribute,
  `profile_env_placeholder`. It is unset by default, which keeps the old behaviour.
- **Defaults:** none changed.
- **Dependencies:** the `broker` extra (and so `all`) gains the upper bound `opentelemetry-api<1.46`.
- **Connection URLs:** a written-out login no longer carries `protocol`, `resource` or `get_source_fn` in its URL
  query. Nothing in dag-tools read them there. A Postgres source or destination written with them was refused before
  it connected, and now connects. No asset key moves.

### Added

- `profile_env_placeholder` on `CustomDbtProjectComponent`: text that stands in, while the component loads (for
  example `dagster-dbt project prepare-and-package` in an image build without secrets), for an `{env: NAME}` whose
  NAME is unset, so `dbt parse` passes. A run still refuses the unset NAME. An unset `database` or `schema` from
  `connection`/`io_manager` is refused at load. An empty value is refused. Write plain text such as `unset`: Dagster
  renders YAML strings natively, so `None` would arrive as no placeholder. One new optional attribute, default unset
  (behaviour unchanged); no existing signature, export or default changed.

### Fixed

- The `broker` extra bounds `opentelemetry-api<1.46`. opentelemetry-api 1.46.0 (released 2026-12-04) breaks
  fastapi 0.165.1, which calls its `_logs.get_logger` with positional arguments: every request to the broker or
  the gateway failed with a `TypeError`. A fresh install resolved the pair; the bound picks 1.45.x. One new upper
  bound in `broker` (and so `all`); no signature, export or default changed.
- `protocol`, `resource` and `get_source_fn` in a written-out `source_config`, `dest_config` or `staging_config`
  (and anything else built by `config_to_credentials`) no longer reach the connection URL's query. Before: a
  postgres login carrying any of them was refused by libpq before connecting, and the DB2 dialect ibm_db_sa 0.5.0
  copies every query key into its DSN. The driver is still read from `protocol`/`resource`. No asset key moves.
  No signature, export or default changed.

## 0.23.0 — 2026-12-04

**Three things to know before upgrading.**

- **The DB2 date arithmetic is untested against a real DB2.** On DB2, a `row_filters` relative date renders
  `CURRENT DATE + (CAST(? AS INTEGER)) DAYS`. The tests show the SQL that is generated, not that DB2 accepts it. Run
  one pipeline against your DB2 before you rely on it.
- **A schedule's `missing` defaults to `fail`.** In `ScheduleComponent`, a key that no component in the code location
  builds fails the load, naming the schedule, its file and the key. Set `missing: skip` on that schedule to leave such
  keys out instead. The dlt factory's per-pipeline schedules drop a missing dlt key silently, so a schedule moved
  from there can fail where it loaded before.
- **A contract mapping's `where` gains `<`, `<=`, `>`, `>=` and `between`, but it refuses a relative date.**
  `{relative: today | now, days: N}` is accepted only in a dlt pipeline's `row_filters`. A mapping that uses it fails
  at load.

Cut at `ca58609`, the merge of #203. It carries everything merged since `v0.22.0`: #199, #200, #201, #202 and #203.

- **Signatures:**
  - `validate_where` gains the optional keyword `allow_relative` (default `False`).
  - `callback_for` gains the optional keyword `reference`.
  - Existing calls of both are unchanged.
- **Exports:** `ScheduleComponent` is new, and `WHERE_OPS` gained five values.
- **Defaults:** no default of an existing export changed.
- **Dependencies:** four new opt-in extras for dbt adapters. No existing extra and no declared pin changed.

### Added

- **Four opt-in dbt adapter extras: `dbt-snowflake`, `dbt-databricks`, `dbt-clickhouse`, `dbt-sqlserver`**, each `>=1.8,<2` (one adapter each, nothing else). They are not in `orchestrator` (which still carries only `dbt-postgres`) and not in `all`: each adapter pins its own dbt-core range and dbt-sqlserver often trails, so one install carrying them all would resolve against the slowest, and CI installs `.[all]`. A separate workflow, `dbt adapter extras` (`.github/workflows/dbt-extras.yml`), installs all four with `orchestrator` and imports each plugin, on a change to `pyproject.toml`, `uv.lock` or the workflow, and weekly. `uv.lock` now resolves them, which moved two transitive packages (certifi 2026.2.25 to 2026.11.20, dbt-adapters 1.22.8 to 1.24.6); images and CI install with `uv pip install` and resolve fresh, so only `uv sync` users see it, and no declared pin changed. No signature, export or default changed; no existing extra changed.

- **`ScheduleComponent`** (`dag_tools.components.schedule`, new export): one YAML file of several schedules, each one asset job over keys (or a Dagster selection string) from any component, with Kubernetes size tags and a cron. Selections resolve when the code location loads; a missing key, an empty selection, an unknown size or a misspelt key fails the load. Schedules start STOPPED unless `enabled: true`. No signature or default of an existing export changed. `check_stage_names` (so `dag_tools.project_defs`) now also refuses a job name or a schedule name defined in two YAML component files, naming both files. Dagster already refused such a project at load, naming only the job, so nothing that loaded before is refused now.

- **Ordering operators and a relative date window on the shared row-filter grammar.** A dlt pipeline's `row_filters` and a contract mapping's `where` gain `<`, `<=`, `>`, `>=` (one `value`) and `between` (`values: [low, high]`, inclusive); literals are an integer or an ISO-8601 date / datetime string, and plain text ordering is refused. `row_filters` alone accepts `{relative: today | now, days: N}`, rendered on the database from the server's clock and time zone with `days` a bound parameter (PostgreSQL, SQL Server, Snowflake, ClickHouse, Oracle, DB2; another dialect is refused at compile). DB2 uses a labelled duration, `CURRENT DATE + (CAST(? AS INTEGER)) DAYS`, not `ADD_DAYS`, which only newer releases have. The DB2 form is untested against a real DB2: the tests show the SQL generated, not that DB2 accepts it. Signature, export, default: `WHERE_OPS` (an export) gained five values; `validate_where` (an export) gained an optional keyword argument `allow_relative` (default `False`, so every existing call is unchanged); `RowFilter.op` in `row_filters` accepts more values; `ordering_literal_kind` and `RelativeDate` are new names. No default changed. A mapping given a relative date is refused at load. No existing operator changed behaviour: the six earlier operators validate, render and evaluate as before in both features; the type refusals apply only to `<`, `<=`, `>`, `>=` and `between`.
- **`row_filters` checks the columns of every filtered table on the first adapter call of a run.** Before, the check ran per table, so in a multi-table pipeline table 1 could load before table 2's bad column was found; now the run fails naming pipeline, table and column before any rows move. The per-table check stays, and a reflection error (a permission error, an unusual object type) skips the early check and leaves the per-table check as before. No signature, export or default changed.

- **`query_callback` in a `DltPipelineComponent` pipeline's YAML** names a Python function, `"package.module:attribute"`, as the pipeline's dlt `query_adapter_callback`, for a filter `row_filters` cannot express. It is resolved at load (a bad format, an unimportable module, a missing or non-callable attribute or an unusable signature fails the load naming the pipeline), takes `(query, table)` or `(query, table, incremental, engine)`, runs after `row_filters` when both are set, and is refused on a source that builds no SQL query. The dev loader honours it through the same function. Signature change: `callback_for` gained an optional keyword argument `reference` (existing calls unchanged). No export and no default changed.

## 0.22.0 — 2026-12-02

**Two changes can affect an upgrading deployment.** Both come from #196 and both concern `DltPipelineComponent`:

- **A quoted number in `source_config`, `dest_config` or `staging_config` now stays a string.** `port: "5432"` used to
  arrive as the int 5432 and now arrives as the str `"5432"`; `"1.10"` stays `"1.10"` instead of becoming 1.1. Write
  the value unquoted (`port: 5432`) where the number is wanted. A string port still builds the connection, and
  templates such as `"{{ env('PORT') }}"` render as before.
- **`source_config`, `dest_config` and `staging_config` are now `Settings` fields** (`dag_tools.utils.settings`), which
  is what keeps YAML strings as written. A signature change. In Python the fields are still `Dict[str, Any]`, so a
  component built with plain dicts needs no change.

Cut at `9c46fbc`. The release that lets a deployment be written in YAML alone: a server login declared once in
`ConnectionsComponent` (#186) and used by dlt (#188), by dbt (#185, #191) and for DataHub (#193); a dlt stage that reads
what an upstream stage wrote (#189), with its keys taken from the upstream's built assets, and `source_keys` for a stage
built elsewhere (#196); `dagtools dbt`, and `dagtools dlt` resolving those references (#192); and one entry point,
`dag_tools.project_defs`, that refuses a pipeline name or asset key two components share (#193). Also the filesystem
`modification_date` cursor fixed for YAML (#197), the synthetic `ev_versions` demo dataset (#181, re-pointed by #190),
the lane-trailer ruling corrected (#184), and the upgrade notes (#194) with the local floor setup (#198). Apart from
the two changes above, everything is new and optional. **No asset key moves.** Two signatures change:
`build_runnables_from_defs` gains the keyword `defs_root`, appended last, and `DltPipelineComponent`'s
`source_config`, `dest_config` and `staging_config` become `Settings` fields (#196). Component references
(`connection`, `io_manager`, `upstream`) need Dagster 1.12.3 or newer.

### Read this first if you upgrade

Existing configuration needs no change, except a quoted number in a dlt config (the first bullet below):
everything under Added is new and optional. What the connections
work replaces and what it sits beside is on one page: [docs/connections-summary.md](docs/connections-summary.md).
These are the changes an upgrading deployment can meet:

- **A quoted value in `DltPipelineComponent` `source_config`, `dest_config` and `staging_config` now stays a
  string.** `port: "5432"` used to arrive as the int 5432 and now arrives as the str `"5432"`; `"1.10"` stays
  `"1.10"` instead of becoming 1.1. A string port still builds the connection. Write the value unquoted
  (`port: 5432`) where the number is wanted. Templates are unchanged: `"{{ env('PORT') }}"` still renders to an int.
- **`dagtools dlt` resolves `source_config.connection`, `dest_config.io_manager` and `source_config.upstream`**
  from the named components' defs files, where it used to refuse them by name.
- **Env templates in a file `dagtools` reads also accept `{{ env('NAME') }}` and `{{ env["NAME"] }}`**, as Dagster
  does, besides `{{ env.NAME }}`.
- **`DatahubLineageComponent`: a `server` given as an `EnvVar` whose variable is unset loads as no server**, so the
  code location loads; before, it failed to load. A YAML `{{ env('X') }}` server behaves as before.
- **dbt DataHub publish: when the server comes from a connection, an unset server variable fails the publish naming
  it** (logged; the dbt build continues) instead of publishing to localhost. A server written out behaves as before.
- **Beside them, the names refusal on the entry point.** A code location loaded through `dag_tools.project_defs` is
  refused at load when two `DltPipelineComponent` files use one pipeline name (before, they silently shared dlt
  state), or when two YAML components build one asset key (Dagster refused that already, naming only the key). A
  deployment that moves to the entry point may meet this refusal for the first time; the fix is a different `name:`
  on one pipeline. A deployment that keeps its own `definitions.py` is checked only if it calls `check_stage_names`.

### Added

- **Test: the Dagster class the cross-file asset check relies on still imports.** `project_defs` imports
  `PythonFileDecl` from `dagster.components.core.decl`, which Dagster does not export, and skips that check quietly
  if the import fails. `test_project_defs_dagster_internals.py` fails naming the class when it cannot be imported on
  a Dagster that has the entry point. Tests only; no signature, export or default changes.

- **A YAML-only project has one entry point.** New module `dag_tools.project_defs` with `defs` (a
  `@dg.definitions` function, Dagster 1.11+) and `check_stage_names(tree)`. A code location points at
  `python_module: {module_name: dag_tools.project_defs, attribute: defs}` with `DAG_TOOLS_PROJECT_ROOT` set; no
  `definitions.py`. Before building, a dlt pipeline name used by two `DltPipelineComponent` files, or an asset key
  built by two YAML components, is refused naming both files. New helper `pipeline_name` in
  `dlt_pipeline/component.py`, which `build_defs` now calls for the name it used to read inline (same value).
  No existing signature, export or default changes.

- **DataHub's server and token can come from a connections file.** New optional key `datahub_config.connection`
  (`{component: <path under defs>, name: <name>}`, Dagster 1.12.3+) on `CustomDbtProjectComponent` and
  `DatahubLineageComponent`. Only `server` and `token` are read; `protocol` is ignored, another key or one also
  written in `datahub_config` is refused by name. The dbt publish step now fails naming an unset `server` variable,
  only when the server comes from a connection; a written server behaves as before. `DatahubLineageComponent` reads
  an unset `server` variable as an absent server (it raised a validation error before). No existing signature,
  export or default changes.

- **`dagtools dbt`, and `dagtools dlt` resolving references.** New `dagtools dbt env|run --defs <defs.yaml> [--defs-root] [--env-file]`: `run -- <dbt args>` builds the variables a `CustomDbtProjectComponent`'s YAML derives (`profile_env`, `connection` / `io_manager` + `profile_env_prefix`) and runs the native dbt CLI with them, for the child only. `dagtools dlt run|env` no longer refuse `source_config.connection`, `dest_config.io_manager` and `source_config.upstream`: they are read from the named components' defs.yaml by the same functions the component runs (new `dag_tools.dev_defs` with `DevContext`, `render`, `defs_root`, `load_env_file`; new `resolve_references` in `dlt_pipeline/upstream.py`, which `DltPipelineComponent.build_defs` now calls; Dagster 1.10 resolves them locally too), and both commands take `--defs-root` and `--env-file` (a `.env`, never overriding a set variable). `dagtools dlt env` lists the variables of the referenced components too. Env templates in a defs file accept `{{ env('NAME') }}` and `{{ env["NAME"] }}` as well as `{{ env.NAME }}`. One signature changed: `build_runnables_from_defs` gains the keyword `defs_root: Optional[str] = None`, appended last. New export `dag_tools.dlt_dev.all_env_vars`. No existing export or default changes.

- **`CustomDbtProjectComponent` fills `profile_env` from a connections file.** New optional keys `connection` and `io_manager` (`{component: <path under defs>, name: <name>}`, Dagster 1.12.3+) and `profile_env_prefix`: each setting of the named connection, or the merged settings of the named SQL IO manager, becomes `<prefix>_<KEY>`, `{env: NAME}` kept; `io_manager` also sets `io_manager_key`. The component's `load` is overridden to read them, since `prepare-and-package` never builds definitions; new private module `dbt_project/connection.py` (the dlt helpers are untouched). No existing signature, export or default changes.

- **A dlt stage reads what an upstream dlt stage wrote.** New optional key `source_config.upstream`
  (`{component: <path under defs>, pipeline: <pipeline key>}`, Dagster 1.12.3+) on `DltPipelineComponent`: the
  upstream's destination gives the login and `schema`, and each downstream `sources` entry (a table the upstream
  wrote) becomes the asset key it depends on, passed to `create_dlt_assets` as asset keys. dlt still reads the
  database. New helpers `written_table_name` and `destination_asset_key` in `dlt_assets_factory`, factored out
  of `CustomDagsterDltTranslator.get_asset_spec`, which calls them; its behaviour is unchanged. `dagtools dlt`
  refuses the key by name. No existing signature, export or default changes.

- **dlt reads its source login and its destination from `ConnectionsComponent`.** New optional keys
  `source_config.connection` and `dest_config.io_manager` (each `{component: <path under defs>, name: <name>}`,
  Dagster 1.12.3+) on `DltPipelineComponent`: dlt writes where the named SQL IO manager reads, and that IO manager's
  `schema` and key become each pipeline's `dest_schema` and `io_manager_key`. New SQL IO manager resolver name
  `dlt` (`get_source_fn: dlt`, `schema.table` from the last two key segments), still replaceable with
  `set_source_fn_for_asset_class("dlt", ...)`. New `ConnectionsComponent` methods `connection_config` and
  `resource_config` (`{env: NAME}` kept as written). `dagtools dlt` refuses the two keys by name. New dev
  dependency `pgserver`. No existing signature, export or default changes.
- **`ConnectionsComponent`: a server login declared once, resources built from it in YAML.** `connections` holds
  named settings; `resources` builds IO managers (`sql`, `arrow`, `delta`, or any dotted-path resource class)
  from them, and `{env: NAME}` is read when a run uses the resource, not at load. New export
  `dag_tools.ConnectionsComponent`; it reads its settings with `as_written` from `dag_tools/utils/settings.py`,
  shared with the Databricks and dbt components. No existing signature, export or default changes.
- **`CustomDbtProjectComponent.profile_env`: the variables `profiles.yml` reads with `env_var()`.** A
  mapping of name to value, where `{env: NAME}` takes the value from another variable. They are set
  before dbt parses the project and before it runs, so a connection can be given in the component's
  YAML. An unset `{env: NAME}` fails the run and not the load. New optional field, nothing set when it
  is left out; no existing signature, export or default changes.
- **`ev_versions`: a synthetic demo dataset whose amounts carry a version.** Registered beside
  `ev_fixture` when `DAG_TOOLS_DEMO_MODE` is on, so a reader that compares versions has rows to read.
  The CSV is the consumer's own sample, copied byte for byte. The release does not materialize it
  and nobody is granted it; the steps that publish it are in `docs/plans/ev-versions-sandbox.md`.
  It replaces `program_b_versions` (#181), which was never released. New module-level asset and
  constants in `mesh_demo_assets`; no existing signature, export or default changes. A deployment
  with demo mode on gains one asset; with it off, nothing changes.

- **`source_keys` on a `DltPipelineComponent` pipeline: read tables an earlier stage wrote, by asset key, from YAML.** `source_keys: ["dlt/staging/stage_one/orders", ...]` takes keys in Dagster's own string form (`AssetKey.from_user_string`), each with at least database/schema/table; the asset depends on each key per table, exactly as `create_dlt_assets(sources=[AssetKey(...)])` does from Python. Use it for a stage built in Python or outside the project; `source_config.upstream` covers a stage in the same defs folder. Refused naming the pipeline: a non-string entry, a key with fewer than 3 segments (`process_sources` still prints and skips it for Python callers), `source_keys` beside `sources` or `source_config.upstream`, and two keys with one table name. `table_config` and `row_filters` match the keys' last segments, lower-cased. `dagtools dlt` runs the same function (`dlt_pipeline/source_keys.py`); `--tables` keeps the keys it names and refuses a name matching none. New YAML key; no signature, export or default changes.

### Changed

- **`source_config.upstream` takes its keys from the upstream's built assets and accepts a written-out or filesystem destination.** `resolve_upstream` builds the upstream with `context.build_defs` (Dagster 1.12.3+; older load contexts have neither `build_defs` nor `load_component`, so it is refused by name) and reads the asset keys of the specs stamped with the pipeline, so `base_distinction` segments and renamed tables are in the key; `dagtools dlt` passes the same keys (`DevContext` gains `build_defs` and a `path`). The login is the upstream's destination, written out or through `io_manager`; a written-out destination may name its driver `drivername`, `protocol` or `resource`, the spellings `config_to_credentials` accepts (new helper `driver_name` in `dlt_assets_factory` holds that rule), and the downstream login carries it as `drivername`; a filesystem destination gives its credential fields and `destination.bucket_url`. Dropped refusals: the upstream must use `io_manager`, must name a `database`, must read a SQL database. Kept: snowflake and clickhouse destinations (reasons in the message); a circle of stages is refused naming the chain. New asset metadata `dag_tools/dlt_pipeline` on every dlt asset `DltPipelineComponent` builds. No signature or export changed (`DevContext` gains a method, a keyword `path` and `_share`); `source_config.upstream` now builds the upstream, so loading a downstream file builds the upstream's source. No default changed.

- **`DltPipelineComponent` `source_config`, `dest_config` and `staging_config` keep quoted strings as written.** Dagster reads every non-template string in component YAML as a Python literal, so `"5432"` became 5432 and `"1.10"` became 1.1; a bucket, key prefix, password or version made of digits could not be written. The three fields are now `Settings` (`dag_tools.utils.settings`, as `ConnectionsComponent` uses); `staging_config` is `Optional[Settings] = None`. Templates (`"{{ env('PORT') }}"`) still render, and `connection`, `io_manager`, `upstream` and `{env: NAME}` pass through unchanged. A signature changed (the field types of `DltPipelineComponent`); no export and no default changed. Behaviour change: a quoted literal such as `port: "5432"` was an int and is now a str. No YAML in this repo writes one, and a str port still builds the connection (`config_to_credentials` sets it and dlt reads it back as 5432), so nothing is coerced there.

### Fixed

- **A YAML `modification_date` cursor on a filesystem source reaches the file lister.** `table_config`
  cursors and `hints:` arrive as a dict, and the filesystem branch of `build_dlt_source` recognised only a
  `dlt.sources.incremental`, so the cursor stayed on the parquet rows: a `modification_date` column was
  tracked (or missing) and every file was re-read each run. A dict naming `modification_date` is now made a
  `dlt.sources.incremental` for `filesystem(...)` and taken off the rows, as the Python form always was.
  No signature, export or default changed.
- **Every unit of a filesystem pipeline keeps its `modification_date` cursor.** The filesystem branch moved the
  cursor to the lister by deleting it from the config's own hints, which every unit of that config (two
  schemas holding a table of one name), every later build of it, and any pipeline built from the same hints
  dict in Python read afterwards. Those got no cursor at all: every file re-read each run. The hints are now
  left as written, and each unit gets its own cursor. No signature, export or default changed.

### Known limits

These are unchanged in this release and planned for the next.

- **One source table read by two pipelines fails the location load.** When a table is read by a YAML
  `DltPipelineComponent` and by a Python pipeline, or by two components, both declare an external `AssetSpec`
  for its key, and the component adds metadata to one of them. Dagster refuses the two conflicting specs.
  Until it is fixed, read such a table from one place.
- **Two YAML files cannot share one dlt pipeline name.** Each component's pipeline name must be unique across
  the location, so two stages that write to one dlt pipeline (one state) must stay in one file, or one of
  them in Python.

## 0.21.0 — 2026-12-01

Cut at `3cb00e6`. The release that adds Airbyte (#177) and Databricks (#182) as components, and
makes dbt lineage join up: a model's upstreams are named the way models are, and a dbt source
joins the asset that fills its table (#178, landed by #179). Alongside them: dlt destination
credentials that carry their declared fields (#170), colliding dlt pipelines refused by their
YAML keys (#180), the `broker` extra's missing imports (#168), the gateway's unused payload
removed (#169), and the mfg_trace fixture (#148). **Asset keys move** in three cases: dlt staging
on an S3-compatible store with a dotted endpoint or `databricks` over Azure (#170), dbt sources
after the first of a kind, and dbt keys on dagster-dbt 0.26 (#178). Each starts a new history
in Dagster; the entries under Fixed and Added say which.

### Added

- **`DatabricksTaskComponent`: Databricks notebooks, scripts and other tasks as assets.** Each entry of
  `tasks` is an asset that a one-time Databricks run materializes, in a Dagster Pipes session over DBFS
  or a Unity Catalog volume. `build_databricks_defs(attributes)` gives the same definitions to a
  hand-written `Definitions`. New exports in `dag_tools.components.databricks_task` and
  `dag_tools.DatabricksTaskComponent`; the `orchestrator` extra names `databricks-sdk`, which
  `dlt[databricks]` already installed. No existing signature, export or default changes.
- **`CustomDbtProjectComponent` sets an IO manager per project and loads from a hand-written
  `Definitions`.** `io_manager_key` names the IO manager that reads a project's tables.
  `build_dbt_defs(attributes, base_dir)` takes the component's YAML attributes as a mapping and needs
  no component tree; `build_dbt_component` returns the component itself. `build_defs` accepts `None` in
  place of a context. New field, default `None`; new exports in `dag_tools.components.dbt_project`;
  no existing signature or default changes.
- **`AssetNormalizationRegistry.register_table` names the asset that fills a physical table.**
  `AirbyteComponent` registers every table it knows, so a dbt source over a connection with a table
  prefix joins the Airbyte asset. The Airbyte component has to load before the dbt one. New export
  only. A dbt source whose table is registered takes that key instead of the one the prefix rules give.
- **`AirbyteComponent`: an Airbyte server's streams as assets, with an IO manager per
  connection.** All of it is set in YAML: the API connection, the selection, the destination types, the
  credential variable names and whether the assets are external or run the sync. The API is read when the
  code location loads and runs reuse that reading, so a run does not need Airbyte to be up.
  Nothing secret is in the stored reading, and passwords are read from the environment when a run
  starts. `AirbyteSpec.from_config` accepts an `airbyte: {config: {...}}` block, and
  `build_airbyte_project` gives its assets and resources to a hand-written `Definitions`. There is
  no new dependency: the client is plain `requests`. Example in `examples/airbyte`, tests in
  `test_airbyte_component.py`. New exports only (`dag_tools.AirbyteComponent` and
  `dag_tools.components.airbyte`); no existing signature, export or default changes.
- **`examples/mfg_trace/fixture/`: a template fixture that stands in for both sources the
  mfg_trace template needs (#148).** `python fixture/seed.py` builds one sqlite file with five
  relations and no warehouse, no credentials and no committed binary. Three of them are the
  as-designed / as-built half: structure with revisions and effectivity, built units, and
  installations, including one replacement and one parent the part list cannot see. Two are
  the test-data half, and their columns are **exactly** the two conform mappings'
  `source.columns`. That makes the fixture real stage-1 input rather than a picture of it, and
  a test holds the two equal. Each thing the curated layer has to get right is planted on its
  own key, with one more key planted with nothing, so a fixture broken everywhere cannot pass
  as one planted somewhere. It is a seeder rather than a `DltPipelineComponent` instance,
  deliberately: the step-parameter relation already carries dlt's own `_dlt_*` columns, so
  extracting it again would be dlt reading itself. The README section names every plant.
  `test_mfg_trace_template_fixture.py` has 28 tests. Example and tests only; no signature,
  export or default changes.

### Fixed

- **`CustomDbtProjectComponent` names a model's upstreams the way it names the models.** Only a node's
  own key went through `AssetNormalizationRegistry`; its dependencies kept dagster-dbt's default names,
  so the lineage between two models, and from a model to its sources, pointed at assets that do not
  exist. Dependency edges change; asset keys do not. On dagster-dbt 0.26 no key was normalised at all,
  so there both change, and `execute` with `datahub_config` no longer fails for want of
  `get_cli_args`. No signature, export or default changes.
- **`AssetNormalizationRegistry.apply` no longer alters the rule it applies.** It appended the database,
  schema and table of each source to the registered prefix, so every later source of that kind carried
  the earlier ones in its key. Affected source keys change. No signature, export or default changes.
- **`pip install "dag-tools[broker]"` alone can now import the Arrow, Delta and S3 IO
  managers.** The `broker` extra already named those three modules as consumers and declared
  `s3fs`, `fsspec` and `universal-pathlib` for them. But they also import `dagster`,
  `dagster-aws` (in `s3.py`) and `pandas` at module level, and none of the three was on the
  extra, so the import worked only in the user-deployment image, which installs all three on
  its own line. They are declared now, bare. The `orchestrator` extra's floors are not copied
  over, because no release of any of the three has been measured broken through this extra.
  `test_io_manager_declared_imports.py` now sweeps the import surface against `broker` as well
  as `orchestrator`. It failed on the old extra. `test_control_the_broker_sweep_sees_what_it_used_to_lack`
  is there so that this sweep can still fail. The image resolves the same set it did before.
  No signature, export or default changes.

- **A dlt destination's credentials carry the fields their own class declares, so a MinIO or
  Azure asset key names its server again.** `config_to_credentials` set the parts of a
  connection string as attributes and put every other key in `creds.query`, which only a
  connection-string class reads. On `AwsCredentials`, `AzureCredentials` and
  `DatabricksCredentials` the declared fields therefore stayed `None`, and those fields are
  where the asset key's prefix comes from. A MinIO staging asset was keyed
  `dlt/<bucket>/...` while the next pipeline, which names its upstream in configuration,
  depended on `dlt/<server>/<bucket>/...`, so the two assets were never joined. It also wrote
  the raw `drivername` back over the resolved one, so `databricks` over Azure storage was
  built as a Databricks destination with no account, container or path in its keys.
  **Asset keys move.** A staging asset on an S3-compatible store with a dotted endpoint host
  gains the host's first label, and a `databricks`-over-Azure asset gains account, container
  and first path, so either starts a new history in Dagster under the new key. ClickHouse,
  Snowflake, SQL Server and DB2 keys do not change. **Behaviour that used to be dropped is now
  applied:** a `databricks` config with `server_hostname` builds (it raised on an empty one);
  `drivername: postgres` builds a postgres destination (it fell back to filesystem, so data
  landed somewhere else); ClickHouse's `http_port` and an integer `secure` are honoured (the
  defaults won). Under `dagster dev` two of the environment variable names derived from the
  driver change with it: `DESTINATION__FILESYSTEM__...` for `databricks` over Azure and
  `DESTINATION__POSTGRESQL__...` for `postgres`. Two limits are unchanged: an endpoint host
  with no dot still adds no server to the key, and the Azure host is read as written in
  `bucket_url`. `test_dlt_credential_fields.py` builds each key through the code the asset and
  the dev loop share, and `test_control_the_old_loop_loses_the_server` replays the old one. No
  signature, export or default changes.

### Removed

- **The central gateway's unused directory-check payload.** `topaz_decision` built a second,
  directory-shaped request (`check_payload`) on every call and never sent it. It sat beside a
  comment saying the endpoint might be a directory route, so a reader looking for whether the
  gateway queries the directory had to notice that the payload was dead. It is removed, and
  the comment now names the one call that is made. The request the gateway actually sends is
  byte-for-byte unchanged. `test_gateway_single_authorizer_call.py` asserts that the package
  names exactly one authorizer endpoint and no directory route, and that only the gateway names
  it. A control plants a directory route so the scan is shown to find one. invincible-agent
  #524 relies on this property. No signature, export or default changes.

### Changed

- **Two `DltPipelineComponent` pipelines whose names collide are refused by their YAML keys.** The load
  already failed, but Dagster named only the generated definition (`dlt_p_main_asset`). The error is
  now a `ValueError` raised while the component builds, instead of a `DagsterInvalidDefinitionError`
  later in the load. No signature, export or default changes, and nothing that loaded before is refused.

## 0.20.0 — 2026-11-25

Cut at `f7ac596`. The release that makes the dlt component refuse what it used to get silently
wrong: a misspelt YAML key (#161), a destination that was never built (#162), two unnamed
pipelines sharing one op name (#163), and two source databases landing in one destination
database (#165). Alongside them: the release assets in a fixed order (#164), DuckDB
`configure`, `pydantic` declared and `staging_use_https` sent to ClickHouse only (#166), and
a docstring (#160). Both entries under Changed refuse something that used to be accepted, and
each says what was wrong with it and what to do.

### Changed

- **`get_destination` now raises when a destination it recognises cannot be constructed, and
  warns when it falls back.** The old body printed the error and fell through to
  `return "filesystem"`, so a snowflake, postgres, clickhouse or databricks destination that
  failed to build **became a filesystem destination**: the pipeline ran, wrote somewhere nobody
  had configured, and reported success. dlt mentions the swap in one line of a log of thousands
  — *"The destination dlt.destinations.snowflake:None in state differs from destination
  dlt.destinations.filesystem:filesystem in pipeline and will be ignored"* — and that line says
  "will be ignored" about the destination the operator actually asked for.

  **This is a behaviour change: a call that used to return a destination can now raise
  `RuntimeError`.** It can only do so where the destination was already wrong, and the exception
  names the drivername and chains the original as `__cause__`. No signature, export or default
  changed.

  **There is no flag to restore the old behaviour, deliberately.** Restoring it means writing a
  load to a destination nobody configured and calling the run green, so a caller that really
  wants that has to say so at its own call site by catching the `RuntimeError` — where the
  decision is visible to whoever reads that code, rather than being this library's default.

  The fallback itself is **kept** for an *unrecognised* drivername — that is documented
  behaviour (duckdb reaches it, which is why six test modules monkeypatch this function) — but
  it now logs a WARNING naming the drivername. Until now a load sent somewhere the
  configuration never named announced itself only by the data's absence from the destination the
  operator had written down. Whether an unrecognised drivername should be refused outright is a
  separate question and is not answered here.

- **`DltAssetGroupConfig` now refuses an unknown key (`extra="forbid"`).** This model is built
  from an operator's YAML with `**pipeline_attrs`, so until now a misspelt setting was dropped
  on the floor and the pipeline loaded with that setting simply absent — no error, no warning,
  and a code-location load that reads as a success. The failures that shape takes are not
  cosmetic: a mistyped `cursor` is a full reload every run, a mistyped `row_filters` extracts
  every row of every table while the YAML reads as filtered, and a mistyped `primary_key`
  changes what a merge writes. Each one looks exactly like a correct extraction until someone
  reads the destination. Refusing at the load is the only moment the operator still has the YAML
  in front of them.

  **This is a behaviour change and it can fail a load that used to succeed.** Every shipped
  example was swept and none of them carries a key the model would refuse (the sweep is a test,
  `test_no_shipped_example_carries_a_key_this_model_would_refuse`). Who breaks, and the fix:

  - **A `pipelines:` block with a typo in any setting** — on `DltPipelineComponent`,
    `RestateDltSyncComponent` or `RestateApiSyncComponent`, or in `dagtools dlt dev`. The load
    now fails naming the key. **Fix: correct the spelling.** The failure is the feature; the key
    was doing nothing before.
  - **`RestateApiSyncComponent` YAML carrying `table_config`, `row_filters`, `schedule` or
    `hints`.** That component pops only `primary_key`, `api_path`, `sources` and `name`, so
    those four keys now reach a strict model and are refused. They have never done anything on
    that component, so the previous behaviour was a block of YAML that read as configuration and
    was not. **Fix: delete them.** If you need table-level configuration on an API sync, say so
    — that is a feature request, not a regression.
  - **Anyone constructing `DltAssetGroupConfig` directly in Python with a keyword it does not
    declare.** The field set is unchanged, so only a keyword that was already being ignored can
    break. **Fix: drop the keyword, or check `DltAssetGroupConfig.model_fields` for the real
    name.**

  No field was added, removed or renamed, no signature changed, and no default changed. The
  `*_dev` loader is unaffected: it already filtered an operator's attrs by
  `set(DltAssetGroupConfig.model_fields)`.

  One consequence worth stating for anyone extending a component: the "pop the component-only
  keys" step in each component's `build_defs` is now **load-bearing** rather than defensive. A
  component that grows a new YAML key must pop it in the same commit, or the load fails — which
  is the point, since the omission used to ship as a feature that silently did nothing.
  `test_dlt_config_forbids_unknown_keys.py` reads each component's pop list out of its own
  source and holds it to an independently written one, in both directions, so that list cannot
  go stale behind the compatibility sweep that depends on it.

### Fixed

- **Each dlt unit now gets its own destination credentials, so a second source database no
  longer lands in the first one's.** `_prepare_units` built one destination credentials object
  for the whole call and then mutated it per unit: when the destination named no `database`, the
  first unit filled it with its own and every later unit found it filled and kept it. A call
  carrying two units from two source databases (AssetKey sources resolved through credential
  providers) therefore sent both to the first database, named both pipelines after it and
  reported it as both units' `dest_database` -- no error, no warning, and a run that read as a
  success. Credentials are now built per unit. A destination that names its `database` keeps it
  for every unit, as before, and a single-unit call is unchanged. No signature, export or default
  changed. Regressions: `test_dlt_per_unit_credentials.py` --
  `test_two_units_with_different_databases_each_write_to_their_own` (rows read back out of each
  unit's own destination), `test_each_unit_names_its_own_destination_database_and_pipeline`, the
  planted-defect control `test_control_one_shared_credentials_object_sends_the_second_unit_to_the_first`,
  and `test_a_destination_that_names_its_database_keeps_it_for_every_unit`.

- **A release's assets are attached in a fixed order, and PyPI waits for all of them.** One job
  creates the release -- `build-package.yml`'s `build`, which generates the notes -- and the chart
  and image-record workflows are no longer started by the tag: each is called from a tag-gated job
  that `needs` the creator, so it uploads into a release that already exists instead of polling
  for one, and a failed upload fails visibly. `publish-pypi` now needs the creator and both
  callers, so a release missing its chart or its image record is never published to PyPI. The
  PyPI trusted publisher is unchanged (it is bound to `build-package.yml`, where the publish stays)
  and no credential is added.

- **`ConfigurableDuckDBIOManager.configure` exists.** It mixed in nothing and defined no
  `configure`, so a deployment that configures its IO managers from a config file -- the way the
  Arrow, Delta, S3 file and SQL managers and `DuckDBResource` itself are configured -- failed at
  the first line of its code location with `AttributeError: ... has no attribute 'configure'`. It
  now mixes in `ConfigureFromDict` and takes the INNER block (its fields are flat, as on the Arrow
  manager); `duckdb` takes a dict of `DuckDBResource` fields or a pre-built resource, and handing
  it the outer `config:` level fails on the missing fields rather than building from defaults.
  Regressions: `test_duckdb_configure.py` -- `test_the_inner_block_configures_the_manager_and_its_nested_resource`,
  `test_the_outer_block_is_refused_rather_than_read`, the control
  `test_the_method_is_the_classs_own_not_the_mixins_stub` (the mixin's own `configure` raises, so a
  class that mixed it in and stopped would pass a `hasattr` check), and
  `test_a_configured_manager_writes_and_reads_back`.

- **`pydantic` is declared as a core dependency.** The pure engines (`contract_mapping`, `audit`,
  `documents.mapping`, `otel_api_sync.spec`, `row_filters`) and every IO manager import it at module
  level, and core did not declare it: it arrived only because dagster requires it, and three extras
  declared it on their own. No floor is set, because none was measured. The exemption
  `test_io_manager_declared_imports.py` carried for it is closed, and
  `test_pydantic_is_a_CORE_dependency_not_an_extras` asserts it is core specifically, since an
  extra would still leave a base install unable to import the engines.

- **`staging_use_https` is sent to ClickHouse only.** `get_destination` set it for every destination,
  and it is a field of dlt's ClickHouse configuration alone, so dlt dropped it everywhere else --
  with a WARNING on filesystem and databricks naming a setting the operator never wrote. The
  default `False` is now set in the clickhouse arm; an explicit value still wins there, and an
  operator who writes the key for another destination still has it passed through. Regressions:
  `test_dlt_get_destination.py` -- `test_clickhouse_gets_the_librarys_https_default`,
  `test_an_explicit_clickhouse_value_wins_over_the_default`,
  `test_no_other_destination_is_sent_the_https_key` with its control
  `test_control_the_recorder_does_see_keys_this_function_adds`, and
  `test_an_operators_own_https_key_is_still_passed_through`.

- **A `DltAssetGroupConfig` with no `name` no longer builds a colliding Dagster op name.**
  `name` is `Optional[str]` with a `None` default, so leaving it unset is inside the contract --
  but it was interpolated raw into the op name, which rendered the literal text `"None"` there.
  Two pipelines over one source schema then built the **same** op name and Dagster failed the
  whole code location with `DagsterInvalidDefinitionError: Detected conflicting node definitions
  with the same name "dlt_None_<schema>_asset"`. The fallback is now the **source database**,
  because `(database, schema)` is the unit mapping's own key and so is unique per unit by
  construction. When `name` is set the expression is byte-identical to before, so every shipped
  component is unaffected -- all three set a name -- and no asset key moves: the string is the
  **op** name, not a key. No signature, export or default changed.

- **`get_destination_distinctions` no longer raises on an absent optional credential field, so
  an asset group no longer vanishes for a correctly configured destination.** It read four
  `Optional[str]` fields unguarded. `AwsCredentials.endpoint_url` is `None` for plain AWS S3 --
  the *ordinary* case; it is set only for an S3-compatible store -- so the ordinary case raised
  `TypeError: expected string or bytes-like object, got 'NoneType'`, and the caller's `except`
  swallowed it into a `print`: the whole group disappeared from the code location, reported only
  as `DLT <name> assets could not be instantiated for <db>.<schema>: expected string or
  bytes-like object, got 'NoneType'`. The AWS arm now **recovers** to `[bucket]`, which is what
  that arm already returns when the endpoint pattern does not match, so nothing that resolves
  today moves. The azure, databricks and connection-string arms **refuse by name** instead:
  what this function returns is spliced into asset keys, `AssetKey` rejects a `None` element
  with a `CheckError` raised far from the field that was empty (measured), and a stand-in would
  name something the destination does not have. The message names the field. No signature,
  export or default changed.


- **`config_to_credentials` no longer raises `NameError` on a snowflake destination.**
  `SnowflakeCredentials` was the one class in that function's seven-way dispatch that was never
  imported, so the snowflake arm raised `NameError: name 'SnowflakeCredentials' is not defined`
  at its first line, before any of the operator's config was read. Nothing in the suite drove a
  snowflake config through this function, which is why a missing import survived every release.
  The fix is one eager import matching the other five. Additive. The new
  `test_every_credentials_class_the_dispatch_names_is_actually_imported` walks the function's own
  AST, so the same gap in a future arm fails here rather than in somebody's deployment.

- **`ConfigurableArrowIOManager` and `ArrowResource` now implement `configure`.** Neither mixed
  in `ConfigureFromDict` and neither defined the method, so a deployment configuring its IO
  managers from a config file — the way every other manager in this package is configured — got
  `AttributeError: type object 'ConfigurableArrowIOManager' has no attribute 'configure'` at the
  first line of its code location. Both now accept the inner config block
  (`ConfigurableArrowIOManager.configure({"fs": {"s3": {"common": {...}}}, "uri_base": ...})`);
  the fields are flat, unlike `ConfigurableSQLIOManager`'s single `config:` wrapper, so the two
  take different levels of the same document. Purely additive: a new classmethod and a new base
  class, no existing field, signature or default touched. **`ConfigurableDuckDBIOManager` has
  the same gap and is not fixed here** — it is reported rather than swept up, because a blanket
  "every `Configurable*` is configurable from a dict" rule would also catch
  `TaggedWarehouseResource`, which legitimately has no such seam.

- **`fsspec` and `universal-pathlib` are now declared on the `orchestrator` and `broker`
  extras.** `io_managers/arrow.py`, `delta.py` and `s3.py` import them at module level and
  `pyproject.toml` named neither: `fsspec` arrived because `s3fs` requires it, and
  `universal-pathlib` (`from upath import UPath`) arrived **only** because `dagster` does. Both
  worked, which is the dependency equivalent of a test passing for the wrong reason — an
  upstream that stopped requiring either would break three IO managers for a reason no
  requirement here names. Additive; no floor is declared on either, deliberately, because no
  release of either has been measured broken here (the `s3fs` floor beside them exists because
  0.4.2 *was*). `test_io_manager_declared_imports.py` reads the module-level imports out of
  those three files, so a new undeclared one fails there instead. Note this does **not** make
  `.[broker]` alone sufficient for those modules: `dagster` and `pandas` are undeclared on that
  extra too, and the user-deployment image supplies them on its own install line.

- `_unadvertisable_reason` no longer promises a `/health` field that has never existed. Its
  docstring said its return values were "stable keys for `/health.adr0044.unadvertised`", and
  `docs/publishing-io-managers-to-the-mesh.md` repeated it. The broker's `/health` has never
  carried that key: the withheld-asset reasons go to a log — one INFO line per asset, then one
  WARNING carrying the whole tally once the registration pass finishes. An operator diagnosing a
  deployment that advertises nothing was sent to the payload, found no such field, and could not
  tell "nothing was withheld" from "I am looking in the wrong place", which is the exact
  confusion that function exists to end. Both texts now say where the tally really goes, and
  `test_broker_unadvertised_tally.py` holds them to the code in both directions: the payload may
  not grow the key behind the prose's back (asserted with the tally non-empty, so it cannot pass
  vacuously), and no prose may claim it again. Whether `/health` *should* serve the tally beside
  the other posture numbers is a live question and deliberately left open — the block's
  membership is not pinned, so a new posture number does not fail this module. Documentation and
  tests only; no signature, export or default changes.

## 0.19.0 — 2026-11-24

Cut at `202987f`. The release that gives a caller a way to ask what it may read, and gives a
deployment as-of readers to select (#153, #154, #156).

### Added

- A deployment names the as-of readers it wants, and a name nothing ships refuses at import
  (`DAG_TOOLS_AS_OF_READERS`). Three things read one table, so there is one table:
  `AVAILABLE_AS_OF_READERS` is what the **build** ships, static and known at import, which is what
  lets the chart's render check answer with no pod; `AS_OF_READERS` is what this **process**
  registered, which only `/health` can know; and the variable names a subset of the first. If any
  of the three grew its own list the three would disagree silently and each one individually would
  look correct.
  - The check sits at **module scope**, beside the env reads, and that placement is the change
    rather than an implementation detail. The broker's `lifespan` creates a background task and
    yields immediately — deliberately, because the Dagster/dlt/datahub imports would blow past
    hypercorn's 60s lifespan timeout — so the pod is Ready before anything has loaded, and a
    refusal raised in that task is swallowed into the task object while the pod is already
    serving. At module scope the module simply never finishes importing. A failed Dagster load
    deliberately degrades instead, because an import failure has a competing cost; a reader name
    nobody ships has none.
  - `/health` reports both sets separately (`as_of_readers_available`, `as_of_readers_registered`)
    and carries **no** `as_of_readers_unknown` key: an unknown name refuses at import, so at
    runtime there is no such state, and a key that is always empty reads as reassurance rather
    than as nothing to say.
  - Every unknown name is reported at once, a refused selection registers nothing so no
    half-applied state exists, and `UnknownAsOfReader` subclasses `ValueError` as
    `MissingCredentials` does. An unset or empty value selects nothing, so the setting ships
    inert. Additive: no existing signature, export or default changes.
- Two as-of readers, one file-backed and one table-backed
  (`dag_tools.domain_broker.as_of_readers`): `s3_parquet` and `postgres`. Neither is registered
  until a deployment selects it through the variable above. Delta and Iceberg still wait, under
  the gate this work was accepted with: no reader ships until it can be exercised against a real
  store of that kind.
  - `s3_parquet` answers a **content identity** — `listing-sha256:<hex>` over the dataset's
    sorted `(key, ETag, size)` listing — and `postgres` answers `pg_current_wal_lsn()` carried
    verbatim. Both are an identity, **not an order**: measured against a live server, `'0/9' <
    '0/10'` is true as `pg_lsn` and false as text, which is why the digest carries a label that
    cannot be parsed as a number.
  - A reader may not **hang** the read either, the half the contract does not cover: a reader runs
    inside the authorize call, so an unreachable store with no bound parks every authorize for
    that backend. Bounds are read once at import (a malformed one warns and falls back rather
    than refusing to import) and the S3 client sets `max_attempts=1`, because a retry inside an
    authorize call multiplies the bound by the attempts.
  - **No ClickHouse reader**, on two independent measurements: the minted user cannot read
    `system.parts` at all (code 497), and a reader holds exactly the consumer's credential by
    design; and `max_block_number` provably misses a mutation (`data_version` 1 → 3 while
    `max_block_number` stayed 2). An as-of that stays equal across a real change is the failure
    that reads as correct.
  - This repository's CI names no secret, so the gate has two halves:
    `dag_tools_tests/test_as_of_readers.py` proves construction and semantics in CI, and
    `scripts/verify_as_of_readers.py` runs the same functions — not a copy — against a real
    postgres and a real S3 server behind an env gate, with every prediction pre-registered at a
    confidence level and every refusal paired with a positive control. P7 was predicted wrong and
    is recorded **wrong** in the file rather than quietly corrected.
  - `test_no_as_of_reader_ships_by_default` is renamed
    `test_no_as_of_reader_is_REGISTERED_until_a_deployment_selects_one`, because shipping a reader
    and registering one are two different sets and the old name described the state this build
    left behind. Test-only rename; additive otherwise.
- `GET /api/v1/assets` lists the assets a caller may read (central gateway). A caller that wanted
  to know has had one way to find out: try a read and see whether it is refused — fine for one
  asset, and for a client building a picker a 403 storm that looks exactly like an attack.
  - A listing may not read a **silence** as a refusal. On the read door an authorizer that refuses
    and one that never answers both deny, correctly, because authz is a gate; here both produce
    the identical empty list, and an empty list reads as a sentence about the caller — *you may
    read nothing* — when the fact is that this gateway could not find out. So the gate body moves
    to `topaz_decision`, returning an `AuthzOutcome` that carries `undecided` and a cause token.
    **`check_topaz_authz` keeps its exact signature and three-tuple** because other repositories
    import it, and the allow computation is byte-identical.
  - `assets.list` is its own route id. The audit line names the route, so sharing
    `assets.authorize` would record a listing as a read authorization, and the delegate seam is
    keyed per route, so sharing would widen every existing delegate row to a route nobody
    granted. The consequence is stated rather than smoothed over: **under `enforce`, a service
    delegated only for `assets.authorize` is refused `not_a_delegate` here until the policy rail
    carries a row for `assets.list`** — a policy fact to flag to governance, never a grant to
    infer in code. `_principal` now takes its route as a required parameter, so the next door
    added here cannot silently record its decisions as the read door's.
  - The body carries no counts and no masking rules: with the authorizer down the undecided count
    equals the size of the routing table, so publishing it would tell every authenticated caller
    how much the mesh holds. The counts go in the `ASSET_LIST` log line. The authorizer also
    volunteers `allowed_columns` and `row_filters`, which are the shape of a read, and their
    absence from the body is measured rather than assumed.
  - Candidates come from the routing table by `SCAN`, never `KEYS`, which makes the answer *what
    may you read right now* and agrees with the read door's 404 on the same absence. The candidate
    set counts **distinct** assets: `SCAN` misses nothing present throughout the iteration but
    does not promise each key once, and a keyspace resize during the walk is exactly when it
    repeats — under the load the cost bounds exist for. The repeat check runs before the cap
    check, so `candidate_limit_reached` still means what it says; measured against the pre-fix
    route, a repeat at a full cap returned **only** the repeated urn and never asked about the
    second, readable asset at all.
  - An unreadable routing table is a 503, because an unreadable table is not an empty one. Three
    cost bounds warn and default rather than refuse to boot, since every value still produces a
    correct listing and crash-looping over a typo trades a slow listing for no gateway. A
    deny-listed caller gets the read door's 403 through a now-shared `_denied_sub`, not an empty
    list.

### Documentation

- `docs/file-backed-asset-to-published-dataset.md` walks the producer path for a **file-backed**
  asset at `4fbd272` (v0.16.1), for the engineer whose deployment is pinned below 0.17: write the
  bytes where another process can reach them, advertise the location from the IO manager, let the
  broker register it, check what it actually advertised, read it back. It names the shipped files
  rather than examples, because this path has no runnable example at either pin, and it says so.
  Its version section states what 0.17 and 0.18 changed on the path, starting with the gateway
  image that could not verify an RS256 token — the default — and reported that as
  `token_invalid`, plus the two ways out of it that need no library upgrade.
  - It also records that `_unadvertisable_reason`'s docstring names
    `/health.adr0044.unadvertised`, a key the payload carries at **neither** pin: the per-reason
    withholding counts are logged and summarised at WARNING, never served. The page tells an
    operator to read the log; `test_file_backed_path_doc.py` fails if the key is ever added, so
    the page is corrected rather than left behind.
  - Linked from the README and held to the files it names, the hook a producer writes and the
    `KNOWN_SOURCE_TYPES == set(_MINTERS)` identity its one reassurance rests on. Documentation
    and tests only: no code, signature, export or default changes.

## 0.18.0 — 2026-11-23

Cut at `0ac0cc3`. The release the fleet pins to get the write-credential fix (#143).

### Added

- The broker refuses, or counts, a ticket it did not mint (`dag_tools.domain_broker.unminted_posture`). ADR-0044's minting is per backend, so a ticket for a backend with no minter was served carrying the **producer's own** credential — a write credential, unscoped to the asset, not expiring with the access window. It was counted and labelled, which is how it was found and also why it sat there.
  - New environment variable `BROKER_UNMINTED_POSTURE`: `observe` (**the default — today's behaviour exactly, plus the numbers**) or `enforce`. Read through the shared `parse_posture`, so an unrecognised value fails closed and is logged carrying only the length of the value.
  - The guard sits at the one seam every resolve path returns through, and **before** the ticket is stamped, so a refused read is not counted as a ticket that was issued. Each path declares whether the broker minted; nothing is inferred from `mode` (the producer's word) or from backend membership (the legacy coordinate path's placeholder token is for backends that *have* minters).
  - An unminted ticket carrying **no** credential is not an exposure and is served unchanged. A minted ticket is never refused.
  - `/health.adr0044.unminted_credentials` publishes the posture plus `would_refuse` and `refused` — two per-backend counts that are never summed, because under `observe` a would-refusal is served anyway. A ticket naming no backend counts under `(absent)`, which reads as a backend nobody can name rather than as a rendering artefact. The counts and the log line sit in separate `try` blocks and `/health` answers nulls rather than raising.
  - **Changed default, consumer-visible:** the gateway turned every non-200, non-404 broker response into a 502, which reached a reader as `MeshUnavailable` — telling them to retry and an operator to look at broker health, both the wrong place. A 403 from the broker now forwards as a refusal and classifies as `NotEntitled`. Only the `error` key travels, and only from a dict. No existing signature or export changes.
- Each pod announces at startup the internal door it serves and the one it calls (`dag_tools.central_gateway.internal_door`). `INTERNAL_DOOR_POSTURE=enforce` with an empty callers list refuses every internal call — `callers=0` is a door that admits **nobody**, and it otherwise looks exactly like a door nobody has called yet. The broker's lifespan announced nothing at all, so `BROKER_RESOLVE_CALLERS`, a list only the broker reads, was invisible on the one pod that reads it until a caller was refused.
  - Two lines per pod, because both pods serve one door and call the other. The served side reports the posture, the caller count, `enforce_ready` and the names of the unset variables; the calling side reports `token_ready` and the unset `MESH_SERVICE_*` names. A pod with none of those set sends its own internal calls bare, which `observe` serves and `enforce` refuses as `no_token` — and the one-shot error in `service_headers` fires only once a call is attempted, which is after the thing it would have warned about.
  - `enforce_blockers` extends `identity.enforce_blockers()`, because the door verifies through the identity module: a full callers list with no accepted issuer admits nobody either, and on the broker this line is the only place those names appear. Counts and variable names only, never values, since these lines go wherever logs go.
  - `helm/dag-tools/values.yaml` carries the block **commented out**, so nothing renders by default. It documents that `BROKER_RESOLVE_CALLERS` belongs on the broker — which this chart does not deploy, so setting it on the gateway configures nothing — and that `MESH_SERVICE_CLIENT_SECRET` is delivered through `envFrom`, never `env:`, which would render its value into the Deployment.
  - Additive: no signature, export or default changes, and `GATEWAY_GAUGE_LOG_AUTOCONFIG=0` still disables the log visibility the announcement establishes for itself.

### Changed

- Four statements in docstrings and comments now say which claims are **intended rather than built**: nothing in this library consults a classification to answer an access question. Comment-only — `components/classification_propagation/component.py`, `components/warehouse_source/component.py`, `io_managers/mesh_publishing.py`. No code, signature, export or default changes.

### Documentation

- `docs/warehouse-table-to-published-dataset.md` walks one warehouse table from an unmeasured read to a curated, contracted, classified, published dataset using only examples this repository ships, and states where those examples stop short. Linked from the README and held to the shipped example directories by `test_operator_path_doc.py`.
- `docs/arch/` records are repinned to the then-current master and the roadmap's rows carry their line citations at that pin.
- `docs/arch/ROADMAP.md` row 3 records the write-credential fix as built in code and names the commit and lines it is built at, and states separately what a `proposed` row means. That row says the fix is in no release, which is true of the tree it cites and goes false with this tag; repinning it is a follow-up, not part of this release.

### Repository

- The lane-trailer check no longer exempts a branch inside `lane/` that matches no row of `.githooks/lanes`, and reads a stacked branch's trailer against its lane. CI only; nothing shipped in the wheel changes.

## 0.17.0 — 2026-11-18


### Added

- `DocumentTablesComponent` (`dag_tools.DocumentTablesComponent`) turns bundles of documents into Lance tables. A bundle is a zip or a directory tree, local or on S3, and each one is a dynamic partition.
  - A private mapping YAML supplies every format-specific detail. The library names no document format.
  - Per bundle, the writer deletes and then appends, so a re-run leaves counts unchanged. `write_concurrency` defaults to 1, through a Dagster pool.
  - Also defined: a discovery sensor and, when `maintenance.cron` is set, a maintenance schedule (both stopped by default), four checks at WARN severity, and a maintenance job.
  - The engine lives in `dag_tools.documents` and does not import Dagster.
  - New command `dagtools documents profile` surveys a source before a mapping is written.
  - New optional extra `documents` (`lxml`, `pylance`, `Pillow`, `boto3`, `pyarrow`, plus `tzdata` on Windows).
  - Additive only: no existing signature, export or default changes.
  - Mapping features: scoped indexes (`scope` on an index and on every lookup into it; a null or empty scope matches nothing and is counted in `null_scopes` / `index_null_scopes`), `prefer` to pick one value out of a list by precedence, and `order: keys` on lookups.
  - `document.huge_tree: true` lifts libxml2's built-in parser limits. A document that hits one is rejected naming that option, told apart from malformed XML by a probe re-parse. `max_bytes` still applies.
  - `document.match` globs are path globs: `*` does not cross `/`, and `**` matches whole segments.
  - Opening a bundle lists only that bundle's prefix; maintenance keeps a scalar index on `source_bundle` and reports it as `source_bundle_index`.
  - See `docs/DOCUMENT_TABLES.md` and `examples/document_tables`.
- Document tables read JSON and gain new mapping features. All are additive: a mapping that worked before loads and produces the same rows.
  - `document.format: json`, with JMESPath expressions and every XML guarantee (compiled once, a fast path held equal to JMESPath, coercion never raises, whole-document commit or reject, `expected_paths`). Values arrive typed; non-identifier keys are quoted; a zero-byte file, `{}`, `[]` or a bare scalar gives no rows and no reject; `NaN` / `Infinity` are rejects; a UTF-8 BOM is accepted. `jmespath` is added to the `documents` extra. The profiler now quotes a JSON key that is not an identifier in the paths it writes (`$.Depot."Dock door"`, where it wrote `$.Depot.Dock door`), so its output pastes into `expected_paths`; identifier keys are written as before.
  - `rows` as a chain (`[{as, each}, ...]`), with `from: <level>` (and `from: root` on any table) on columns and indexes, and `index_of: <level>`.
  - `split` (with `keep_empty`) and `extract` on columns.
  - `basename_in: document_dir | bundle_root` file resolution, and a non-text file reference counted as a `<column>_ref` coercion failure.
  - Member tables: `members: [globs]` with `member:` columns.
  - `nulls` (per column, defaulting to `document.nulls`): strings that mean absent, matched whole after trimming, before split, extract, map and coercion.
  - `const`: a constant column, typed by the column's `type` when the mapping loads.
  - `into`: several tables write one dataset and one asset. Their columns and types must be identical; the dataset's metadata carries `rows_by_table`, and `checks.allow_empty` names the dataset.
  - `only_unreferenced` on a member table keeps only members no file column resolved to, counted as `members_kept` / `members_skipped`.
  - The profiler writes structural paths with the engine's own spelling, and a run whose `expected_paths` differ only in key quoting says so once per bundle.
  - Bundle names containing `[`, `]`, `@`, `$` or spaces work for local and S3 sources.
  - Known limits at this release: **XML and JSON are the only formats**, and **throughput is below the 20,000 rows/s target** -- XML runs at 13k to 16k rows/s and JSON at roughly 70-80% of that rate on the same manifest, so both benches fail under `DAGTOOLS_BENCH=1`. The coercion rules were not loosened to reach the target; whether to build a compiled evaluator is a later decision. A changed bundle that already has a partition is not rediscovered and has to be re-materialised by hand, S3 as a source is tested against a simulated bucket only, and Lance on S3 is unmeasured (keep `write_concurrency` at 1 there).
- `qual init --image-record-template REPO=TEMPLATE` and `--image-record REPO=PATH_OR_URL` (both repeatable) declare where a pin's image record is read from; the manifest moves to schema 6 (`InventoryPin.image_record`, additive; a v5 manifest still loads) and the preflight report to schema 4 (`RepoShaCheck.outcome` gains `record_failed`, plus `image_record_source` and `image_record_problem`). A pin with a declared record fails preflight if the record is absent, unreadable, changed, unparseable or names another commit, with no fallback to tag matching. A pin that declares a record must carry a full 40-character lowercase `git_sha`, or `qual init` refuses it and names the survey stage; pins with no record declared are unaffected. `create_qualification` and `run_preflight` gain keyword-only parameters with defaults; nothing existing changes.

### Changed

- **Behaviour change: preflight identifies a code location by image digest, then `sha-<short>`
  tag, then the legacy stamp, and a location that reports none of the three now FAILS
  `deployed_shas_match_pins` when anything is pinned.** Before, a location with no
  `workspace.yaml` stamp was informational, so a Helm-deployed fleet (the chart cannot emit the
  stamp) could never pass and a deployment with no stamps was indistinguishable from a verified
  one. To keep the old leniency for a location that genuinely has no image of its own, waive it
  in the manifest: `qual init --waive-unverified-location NAME=REASON` (a reason is required;
  there is no Q6 flag, so the waiver is part of the immutable record). With **no** pins the check
  still passes, and its detail now says how many locations it could not verify. The report
  schema is 3 (`location_identities`, `unused_waivers`, per-pin `outcome` / `source` /
  `deployed_digest`) and the manifest schema is 5 (`images`, `unverified_waivers`,
  `image_metadata_key`, `sha_tag_prefix`); both are additive and older readers ignore them. The
  test `test_an_unstamped_location_is_informational_not_a_failure` was replaced by
  `test_an_unverified_location_fails_while_an_unpinned_one_stays_informational`.
- `DagsterGraphQLClient.get_code_locations` skips one malformed `displayMetadata` entry with a
  WARNING naming the location instead of discarding that location's metadata.

- **Behaviour change: `registry read-image-record` and `qual init` now refuse a malformed image record they previously accepted** (an empty image list, a malformed or uppercase digest, a repository carrying a tag or digest, a repository listed twice, a naive `recorded_at`, a missing or unknown `schema_version`), raising `ImageRecordInvalid` (a `ValueError`) listing every problem instead of a pydantic `ValidationError`. `record-image` applies the same rules and writes canonical bytes. The model and `parse_image_reference` moved to `dag_tools.qual.image_record`; the old import paths still work.

- **`limits.page_size` on the SystemLink Test Monitor source loses the ceiling this library invented.** It carried `le=1000` while the server declares no maximum and accepted a far larger `take`, so a deployment that had measured its own server could not configure what it measured: the load failed against a bound naming nothing the server said. Only positivity is validated now (`ge=1`), which is a property of the request rather than a reading of any server. The conservative default is unchanged, so a deployment that configured nothing sees no difference -- this only widens what is accepted.

### Added

- **New `dagtools registry record-image --repo R --sha S --image REF@sha256:<hex>`** (repeatable).
  Writes `image.json` immutably beside the commit's inventory; idempotent for an identical set,
  refuses a different one, refuses a reference with no digest, and never touches `latest.json`.
  `qual init` copies the record into the pin. Also `qual init --image-metadata-key`,
  `--sha-tag-prefix` and `--waive-unverified-location`.
- `dagtools registry record-image --from-file PATH` ingests an image-record document CI already published (exclusive with `--image`; it must name `--repo` and `--sha` exactly).
- **New `dagtools registry write-image-record --repo R --sha S --image REF@sha256:<hex> --out FILE`**
  (`--image` repeatable). Renders an image-record document to a file and touches no storage, so it
  needs no `--registry` and no credential. Refuses, naming every problem at once, a reference with
  no digest, one repository given two different digests, or an empty list, and writes nothing when
  it refuses. This is what CI calls; `record-image --from-file` is what ingests the result.
- **CI records every build's image digests, so the preflight check above has something to match.**
  `.github/workflows/build-containers.yml` now writes one image record per master commit — the
  same `ImageRecord` document `record-image` reads, one document and one parser — and commits it
  to a branch of its own, `image-records`, at `inventory/<repo>/<git_sha>/image.json`. That path
  mirrors the registry's own layout, is derivable from a pin's `repo` and `sha`, and on a public
  repository is readable with no credential:
  `https://raw.githubusercontent.com/<owner>/<name>/image-records/inventory/<repo>/<sha>/image.json`.
  A release additionally carries the record as an `image.json` asset on the GitHub release. A
  record is never rewritten: identical bytes are a no-op, differing bytes fail the job. An Actions
  artifact is kept beside it as a convenience, never as the record. A pull request records nothing.

  Because the document has no field for a service that produced no digest, and a record is never
  rewritten, **nothing is published at all unless every service in the workflow-declared fleet
  produced a usable ref** — so a record naming fewer images than the fleet cannot occur, and "the
  file is absent" and "the file is short a service" are one state rather than two readings of one.
  The fleet rule lives in the new `scripts/image_refs.py`, a committed file rather than a YAML
  heredoc, because a rule in a heredoc can only ever be string-matched and never run. The release
  job builds no document of its own — `recorded_at` makes two renders of one commit different
  bytes — it fetches the commit's record, refuses unless the digest it names for each service is
  what that service's release names now resolve to against the registry, and attaches those exact
  bytes. That is what makes "retag, not rebuild means a release's digests equal its commit's" a
  claim this workflow checks rather than a sentence.

  No library change: no signature, export or default. **No credential was added to CI** — the
  mechanism rides the runner's own `GITHUB_TOKEN`, with `contents: write` scoped to the two jobs
  that write a record.

- **The central gateway measures its own signature support at startup, and a process that cannot verify a signed token is not ready.** The other half of the fault recorded under Fixed below: that entry repairs the image and checks it at build time, this makes a running process say so about itself. At startup the gateway signs and verifies a token with each algorithm in `GATEWAY_JWT_ALGORITHMS` -- a round trip, not a registry lookup, because an algorithm can be registered and broken -- and sorts each into one of four buckets. `unsupported` (the library does not register it) and `failed` (registered, a key minted, the round trip did not come back) make `/ready` refuse, before Redis, because Redis is usually fine at the same moment and comes back by itself where an image does not. `verified` and `unexercised` (registered, and this check knows no key family for it) do not refuse, so a future algorithm cannot make a working gateway unready over this check's own ignorance; neither does a check that threw, which is logged at ERROR instead, because an instrument may never break the thing it measures. A **partial** answer is not ready: a gateway able to verify one of two configured algorithms refuses every token its issuer actually mints. `/health` stays 200 and carries the verdict under `signature_support`, since a pod held out of service answers no probe an operator reads and restarting fixes nothing here. The question is asked **once**, in the lifespan: the library is baked into the image and the algorithm list arrives as an environment variable, populated once at process start, so the answer cannot change under a probe and a fix takes a restart, which re-runs it. Keys are minted in memory for the check alone and are never logged, published or sent, and the check reaches no network -- one that needed the issuer reachable would report an outage somewhere else as an image fault.

  **The refusal vocabulary is unchanged.** `identity.REASONS`, its status mapping and every HTTP status are exactly as before: a token this process cannot verify *is* unverified, and a process-level problem does not belong in a per-token answer. No signature, export or default changes, and a deployment already serving verifiable tokens sees no difference.

- **CI fails when `uv.lock` does not record the version in `pyproject.toml`.** The test
  workflow runs `uv lock --check`, so a version bump that leaves the lockfile behind is
  caught on the commit that makes it rather than on the next, unrelated one. The lockfile
  records this project's own version alongside every dependency's, and `uv lock --check`
  exits 1 when the two disagree. No library change: no signature, export or default, and
  **no credential was added to CI**.

### Fixed

- **The central gateway image rejected every RS256 token.** Its Dockerfile installed bare
  `pyjwt`, and PyJWT's signature algorithms live in the optional `crypto` extra
  (`cryptography>=3.4.0; extra == "crypto"`). Without it `import jwt` still succeeds, the
  container still starts and still passes its healthcheck, and only `HS256/384/512` register —
  so a gateway configured for RS256, which is the default, came up clean and refused every
  token as `token_invalid` whatever its signature, while PyJWT's own explanation
  (`RS256 requires 'cryptography' to be installed`) was swallowed by the verifier's broad
  `except`. A deployment fault in a token fault's words. The image now installs
  `pyjwt[crypto]`, and the `broker` extra declares `PyJWT[crypto]>=2.8` for anyone installing
  the library rather than running the image — note that only the Dockerfile governs the image,
  since the gateway's build context never reads the project file.

  New `scripts/check_gateway_signing.py` verifies a freshly minted, in-memory RS256 token on
  both paths the gateway can take (a key resolved through `jwt.PyJWK` and a static PEM, which
  fail differently), and CI runs it **inside the built gateway image, before the push**. It
  needs no network, writes no key material and adds **no credential to CI**.

  `dag_tools.central_gateway.identity` now also logs, once per distinct state, when a
  configured algorithm cannot be verified by the installed library. The refusal reason is
  unchanged: it is still `token_invalid`, so `/health`'s refusal counts and the HTTP statuses
  are exactly as before. No signature, export or default changes.

- **The SystemLink backfill sizing pass pulled and discarded one row of real data per part.** It asked for `take: 1` with `returnCount`; it asks for `take: 0`, which makes moving nothing a property of the request. It also named `limits.page_size` when the server refused it, while the body carried its own hardcoded `take` -- a refusal sending an operator to change a setting that never appears in the request. It names `returnCount`, the one thing the body sends that a server can refuse.

- **A 400 on a multi-id steps batch named `limits.step_filter` whatever the cause**, so an over-long or-chain sent the operator to change the *form* -- whose only other value a server refusing the form refuses too, a dead end while the right diagnosis was available. The batch is re-issued **once** with a single id, the simplest filter this kind can build: accepted means the length was the cause and the message names `limits.step_batch_default` / `limits.step_batch_max` and the size that failed, refused means the form was and the message is today's. Both arms raise. A 400 is never split the way a 504 is, a single-id batch is not probed because nothing is left to tell apart, and the probe does not count as a batch sent. New setting `limits.step_batch_max` (default 20, the longest or-chain a server has answered); the spike gains an opt-in `--chain-ladder` so a deployment can measure its own and raise it in YAML.

- **Two workflows each attached a file to a tag's release by creating one, so every tag also got a second, empty release.** `generate_release_notes` is set on one of the two writers, so which release those notes reached was an accident of ordering: v0.16.0's went to a draft nobody sees and left the published release with no body at all, and v0.16.1 came out the other way round. A release's body is the one thing on a release that cannot be reconstructed afterwards from its assets. The wheel workflow is now the one creator, because it is the one that generates those notes; the chart workflow waits for that release and uploads into it with `gh release upload`, which writes to the release `gh release view` resolves and therefore cannot mint a second one however the race goes. It waits and then **fails** rather than skipping, because a chart silently absent from a release is what a downstream `oci://` dependency discovers later. The two empty drafts from v0.16.0 and v0.16.1 have been deleted and v0.16.0's generated notes moved onto its published release. No library change: no signature, export or default, and **no credential was added to CI**.

## 0.16.1 — 2026-11-16

### Fixed

- **`GenericOracleAckService` no longer retries a malformed payload for the life of the worker.**
  The handler read its payload and raised a plain `ValueError` *before* `ctx.run`, so the retry
  bound added in 0.16.0 never applied to it: the bound bounds the step, and out at the handler
  Restate retries an invocation that failed on a non-terminal error with no `max_attempts`
  anywhere. A payload with `table_name`, `pk_column` or `record_ids` missing was retried with
  backoff indefinitely, and the journal never said what was wrong. Nothing was damaged, which is
  why it went unnoticed — the invocation simply never ended.

  Payload reading now happens inside the bounded step, and a payload that cannot be acted on is
  `restate.TerminalError` on the first failure. The refusal names every problem at once and
  carries **no value** from the payload, because a `TerminalError`'s message travels into the
  Restate journal and back to the caller, and a payload names a table and a column.

  **One malformed payload used to commit rather than loop.** `record_ids` given as a *string* is
  truthy, sliceable and iterable, so the presence check accepted it and the chunker bound it one
  character at a time — an UPDATE that ran, committed, and flipped whatever rows carried those
  single-character keys. That shape is now refused with its own message.

- **`GenericApiSyncService` and `GenericOracleControlService` are converted the same way, so
  nothing in the library still validates a payload outside its step.** Both carried the identical
  defect and both were a loop, not damage.

  `api_sync.process_record` has one payload and **two** steps, and `_validated` is the first
  statement of *both* closures rather than one call before them: the two steps are separate journal
  entries, so a replay can execute either without the other. It refuses a non-mapping payload, a
  missing or non-text `api_path` / `source_table` / `pk_column`, a `pk_value` that is not a single
  identifier, and an `api_path` that does not begin with `/` — that last one joins the base URL by
  *extending its host*, which fails like a name that does not resolve, on the one step here that is
  deliberately unbounded. **The sub-case that sends rather than loops is `row_data` as a string**: a
  string is valid JSON, so the request would be built, sent and quite possibly accepted — a row
  posted to the API as a bare JSON string.

  `oracle_control`'s `_require` now raises `MalformedPayload` from **inside** the step, and both its
  handlers (`write_mei_request`, `signal_load_complete`) read nothing outside one. **The sub-case
  that commits rather than loops is `mei_values` as a string**: the presence check accepted one and
  `build_request_rows` bound it one character at a time — an INSERT that ran, committed, and filled
  the request table with a row per character, which PDM then reads. `build_request_rows`' three
  refusals are `MalformedPayload` too and no longer quote the payload value they refused.

  **No signature, export or default changed, and the raised type is compatible.** `MalformedPayload`
  is a `ValueError` subclass, so anything that caught the old `ValueError` still catches this one
  (AGENTS §6) — which is why the existing `build_request_rows` tests assert `ValueError` unchanged
  and still pass. What a *handler* raises to its caller is now `restate.TerminalError`, because the
  refusal happens inside the step; that is the whole point of the move.

- **`db_retry` gains `terminal_on_refusal`** (additive), which makes only *our own* refusals
  (`MissingCredentials`, `MalformedPayload`) terminal and classifies nothing else. The HTTP step in
  `api_sync` takes it, and keeps no retry bound. `terminal_on_damage` cannot be used there: it reads
  the driver's codes out of the exception text, matching them as standalone numbers anywhere in it,
  and an HTTP failure quotes the URL it failed on — so `404 Client Error: Not Found for url:
  .../orders/18456` would be read as a SQL Server login failure and the call abandoned on the first
  attempt, which is exactly the retry that step exists for. The connecting step beside it keeps
  `terminal_on_damage` and its bound.

- **A structural seal stops the defect returning in a fourth handler.**
  `test_every_payload_handler_refuses_inside_its_step` walks the handler package, finds every
  `@...handler()` whose last parameter is a payload, and fails if any of them touches it outside a
  step — with a planted-defect control, because a check that sees nothing passes otherwise.

- **`dag_tools/restate_handlers/db_retry.py` gains `MalformedPayload`** (additive; a `ValueError`
  subclass, like `MissingCredentials`), the `PAYLOAD_MALFORMED` reason token, and a `classify`
  verdict of `("payload_malformed", "permanent")`. Permanent, never damaging: retrying a payload
  spends attempts, not the account's failed-login budget. No signature, export or default changed.

### Documentation

Nothing in this section changes code. Each item corrects something the docs claimed and the
library does not have, or the reverse.

- **There is no sensor library and no schedule library here, and `llms.txt` said otherwise.**
  `dag_tools/sensors/__init__.py` is empty, there is no `dag_tools/schedules/` package, and every
  sensor and schedule in this repository is built by a component from that component's YAML. The
  old entry also described the S3 sensor as partitioning chronologically from metadata flags; it
  registers one dynamic partition per object key with the slashes replaced, and *excludes*
  `metadata.json` rather than reading it. Corrected in `llms.txt`, `README.md` and `.cursorrules`.
- **`llms.txt` listed 8 of 13 components and 4 of 5 Restate services.** All are now named;
  `GenericOracleControlService` was the missing one, and `ApiCallPlanService` is marked as the
  VirtualObject it is.
- **`README.md` named no IO manager for Snowflake or Databricks, while its YAML examples use an
  `io_manager_key` of `snowflake_io_manager`.** That key is one a *deployment* binds; this library
  ships `dlt` destination support for both and no IO manager for either, which the README now says.
- **The five decisions that existed only in conversation are written down**, in `docs/rulings.md`,
  each dated with its source and who ruled it.
- **`docs/adr/README.md` says which decisions are recorded here.** Data-infrastructure decisions
  are owned and recorded in this repository; governance decisions are owned by `invincible-agent`,
  stay there, and are cited by repo and commit. No decision is recorded twice. The file previously
  said the opposite. It also states the citation rule: a bare `ADR-NNNN` means this repository's
  series, and every citation of another repository's series names that repository.
- **`AGENTS.md` §4r said the mfg-trace conform stage was deferred; it has landed.** Unbuilt stated
  as unbuilt is the rule, and built stated as unbuilt is the same error pointing the other way.
  The transforms it was waiting on (`normalize` against a normalizer document, `in_set`,
  `coalesce` with a `default`, `nullif`) are shipped, and the two mappings are in
  `examples/mfg_trace/conform/components/`.
- **A number announced before its record existed is not a citation, and one had moved.** The
  provisional `ADR-0066` for this work was never allocated, so the three references to it in
  `dag_tools/contract_mapping/` are reworded rather than renumbered.

## 0.16.0 — 2026-11-16

### Added

- **A curated slice for manufacturing test data: two conformed contract documents, a pure
  measurement grammar, and a shipped dbt package that derives three curated models from them.**
  Nothing here is a new signature or a changed default; it is all additive.

  - `dag_tools/systemlink/measurements.py` — a **pure** grammar (no Dagster, dbt, dlt, duckdb,
    sqlalchemy or jinja2 import) that reads a measurement's text and its limits text and answers a
    number, a low or high limit, a comparison code and two flags. One rule table, `RULES`.
  - `dag_tools/systemlink/sql.py` — a generator that reads the same `RULES` and emits the package's
    SQL. `PACKAGE_DIR` names the shipped directory, `REQUIRED_VARS` the four variables a deployment
    must set, `GRAINS` and `ORPHAN_EDGES` the contract tests it generates.
  - `dag_tools/dbt_project_packages/mfg_trace_curated/` — the package itself: three models
    (`test_result`, `test_measurement`, `test_catalog`), a grain-uniqueness test per model, one
    reference test, an uncovered-comparator count, and one hand-written macro. Installed with a
    `local:` entry in a deployment's `packages.yml`; ask the library for the path
    (`python -c "from dag_tools.systemlink import sql; print(sql.PACKAGE_DIR)"`).
  - `examples/mfg_trace/` — the two conformed contract documents, a worked `curated/` dbt project
    with a **sample comparator table**, and a README covering both stages.

  **The comparator table is the deployment's, as the normalizers are.** The library ships no
  comparison codes; it ships the two words `low` and `high`, named after the curated contract's own
  limit columns. A row is `{text, code, bound}` and matching is on the **whole** operator, never a
  prefix: a table carrying `<` does not cover `<=`, and reading it as `<` would publish the right
  number on the right side with the wrong strictness. An operator the table does not carry is
  **kept as text and counted, never dropped and never read as a value** — it publishes no limit,
  the received text is still there to audit against, and the package's `uncovered_comparator` test
  reports it at **warning** severity, because a build that refuses to publish over an unfamiliar
  operator puts the pressure on deleting the row rather than on adding one to the table. It is not
  a parse failure; that flag says a number was expected and not found.

  **`is_latest` is terminal-only.** A non-terminal attempt is never the latest result, whatever its
  sequence number, and a unit with no terminal attempt has no latest row. Tolerance arithmetic runs
  in the warehouse's own exact numeric type, which is one of the four required variables: through
  binary floats a `1.005 ± 0.005` tolerance gives limits that are both wrong and both display as
  right.

  **The package declares a default for none of the four variables.** Two relations, the exact
  numeric type and the comparator table are each a thing this library must not guess, so one left
  unset fails `dbt parse` rather than resolving to something.

  **Stage 1 — the mapping from a source's raw tables onto the two conformed contracts — now
  ships too**, in `examples/mfg_trace/conform/`: one `contract_mapping` component instance per raw
  table. It needed three transforms this library did not have, and they are below. Stage 1 is the
  one place anything from below is named, and it is a file an operator edits when a source renames
  a field, not a library release.

- **Three more contract column types: `timestamp`, `date` and `array<string>`.** The three a
  conformed vocabulary needs, and the three where a lenient reading is indistinguishable from a
  correct one. `timestamp` is carried as UTC and **refuses a value naming no offset**: a naive
  value names no instant, so reading it as UTC shifts every row of a non-UTC source by hours and
  the result still looks like a timestamp. `assume_utc: true` on a column mapping is how a
  deployment declares its source really is UTC, and it is refused on any other type, because a
  knob that says nothing must not look wired up. `date` reads `YYYY-MM-DD` only — a datetime is
  refused rather than silently accepted at midnight, which would pass until the first row carrying
  a time, and the shape is pinned before parsing because `date.fromisoformat` also takes `20240131`
  and week dates. `array<string>` refuses a bare string (iterable, and it would explode into its
  characters) and a set (whose order is not part of its value). A number is refused for both date
  types: epoch seconds and epoch milliseconds are indistinguishable in range for recent dates.
  Purely additive — the five existing types are unchanged.

- **Four more transforms, and a source-block row filter, on `contract_mapping`.** Each exists
  because a source disagrees with a contract about exactly one thing.

  - `nullif` — the value that means absent becomes a real null. A source writing `''` or a
    far-future sentinel instead of a null is the ordinary case, and a reader cannot tell a
    sentinel from data.
  - `in_set` — a membership test over the source's own enum, which is how a boolean flag gets
    derived from a status vocabulary this library may not name. Type-changing, so the mapping
    declares a cast template for the result.
  - `normalize` — a composed, declared rule: `trim`, `upper`, `lower`, `strip`, `replace`,
    `lstrip_zeros` and `split_revision`, applied in order. The single-step case folds could not be
    composed, and a real normalizer is a rule, not a case fold. The rules live in a **normalizer
    document** (`normalizers.path` or `normalizers.url`, the contract's own topology), so the
    identifier grammar is a file an operator edits, not a library release. A `*_raw` companion
    column is the mapping author's own `copy` — nothing generates one, because what to keep
    verbatim is the author's decision.
  - `run_timestamp` — one instant for a whole load, taken from the caller
    (`apply_to_rows(..., run_timestamp=...)`, keyword with a default, so no existing caller
    changes) and from the mapping's declared `run_timestamp_sql` on the SQL route. Every row of
    one load carries the same value; a per-row clock reading would make rows of one load
    distinguishable by when they were written rather than by what they are.
  - `source.where` — a row filter on the source block, on the same shared grammar the dlt
    component's `row_filters` uses, so a filter means one thing in this repo.

- **`table_config`, `row_filters`, a row-count check and `ingest_runs` on `DltPipelineComponent`.**
  `table_config` carries a table's `primary_key` and `history: scd2`; the key is emitted as a
  `merge_key`, so a key absent from a whole load is **not** retired. `history` together with
  `cursor` fails the load naming both. `row_filters` expresses an extraction-side filter in six
  operators. The row-count check asserts a table was not loaded empty. `ingest_runs: true` writes
  one row per run, failed or not, carrying the **root** error's class name and a digest of its
  message, never the message — an exception string routinely carries a DSN, a row of source data
  or a token, and that table is as readable as any other in the warehouse. All four are opt-in;
  a pipeline that declares none behaves exactly as before.

- **A contract `path` may now hold a BUNDLE — several documents in one file.** A deployment
  governs its contracts together, which is how this repo's own example ships them: one file, one
  document per table, separated by `---`. The component read a contract with `yaml.safe_load`,
  which refuses such a stream outright, so it could point only at a single-document file — or at a
  **copy** of one document, which is a second governed text needing a drift test to hold it to the
  first. `expect_contract_id` now **selects** the document from a bundle, and a bundle with no id
  named **fails the load listing the ids it holds**: taking the first document would map against
  whichever happens to be first, and every column name might still line up, which is the failure
  that field exists to catch on a mis-edited path. One field rather than two, deliberately — a
  separate selector would say the same fact twice and would make `expect_contract_id` vacuous on
  the bundle route, since the selection would guarantee the match. A single-document file behaves
  exactly as before, and there the id stays a check.

- **A synthetic source fixture for the example, built by a script rather than committed as a
  binary** (`examples/mfg_trace/bw/`): a second `DltPipelineComponent` instance over a sqlite
  stand-in for a versioned, time-dependent source. Five things the extraction side has to get
  right are planted on their **own keys**, beside a control key that trips nothing — without the
  control, an accidentally-broken fixture filters or refuses every row and reads as a full set of
  successful cases. Runs with no warehouse and no credentials.

### Changed

- **BREAKING (default removed): `filters.terminal_statuses` is now required on the
  `systemlink_test_monitor` source kind, and the library ships no default for it.** It was
  `["PASSED", "FAILED", "ERRORED", "TERMINATED", "TIMED_OUT", "DONE"]` in
  `dag_tools/systemlink/spec.py`, which made one server's vocabulary every deployment's answer to
  the question that decides when a result is complete and its steps are fetched. A server that
  spells any of those differently was reading as a clean extraction that silently collected no
  step. The `filters:` block is therefore required too, since it carries the field; the refusal
  names `terminal_statuses` rather than leaving an operator to find out which field inside the
  block has no default.

  An **empty** list gets its own refusal, because it satisfies a required-field check and means
  nothing is ever terminal: no step would ever be fetched, every result would be re-read on every
  run, and nothing would report any of it.

  `filters.failed_statuses` keeps its list but is now required where it is actually read — under
  `filters.step_detail_for: failed_only`, non-empty. Requiring it unconditionally would force
  every operator to write a list nothing reads.

  To get the old behaviour back, state the old default in your YAML:

  ```yaml
  filters:
    terminal_statuses: [PASSED, FAILED, ERRORED, TERMINATED, TIMED_OUT, DONE]
  ```

  Read it off your own server first; it is a sample, not a recommendation. Nothing in this
  repository was deployed on the default. `examples/mfg_trace/systemlink/component.yaml` carries
  the sample list, and `examples/mfg_trace/README.md` no longer claims the library holds one. No
  signature or export changed.

- **`coalesce` now counts ARGUMENTS, not source columns, so one source plus a declared `default`
  is accepted.** Such a mapping was refused by the arity table while **both** routes already
  implemented it and agreed on it — the row route falls back to the column's `default` when every
  value is null, the SQL route appends it as the last `coalesce` argument. Nobody writes two
  matching route bodies for a shape they meant to refuse, so the arity rule was the mistake rather
  than the feature, and the old message sent an operator to add a second source they do not have.
  A bare one-argument `coalesce` with no fallback is still a no-op and is still refused. `concat`
  is deliberately **not** relaxed alongside it: it has no fallback to count, so a one-source
  `concat` really is a no-op, and a later edit symmetrizing the two because they share the `2+`
  spelling would be wrong. This only accepts documents that previously failed the load.

  The same change closes a two-route divergence of the same class, and moves it to the **load**:
  a `default` the contract's column type cannot take was refused by the row route and emitted as a
  bare literal on the SQL route, where the warehouse either errors or silently coerces — and which
  it does is not this library's to decide. The check calls the row route's own acceptance test
  rather than copying its rules, since a second copy would be the divergence it exists to prevent.
  **Default change**, in the sense that such a mapping now fails the code-location load instead of
  producing SQL whose behaviour depended on the warehouse.

- **The two conformed `mfg_trace` contract documents now declare the grammar rule ids their own
  emitted tests cite**: `null_value`, `wrong_type`, and `non_finite` on the one document carrying a
  float column. `contract_mapping` emits tests under seven ids of its own and the template declared
  two, so `tests_under_undeclared_rules` counted the rest — which is exactly the gap that number
  exists to report: a failure naming an id outside the contract's `rules:` cannot be acted on by
  anyone reading the contract. `non_finite` is declared on the result document only, because the
  step-parameter document's one numeric column is an integer and declaring a rule nothing can trip
  is the mirror vacuity. **This template is dag-tools' published interface**, so a deployment's
  registered superset of it needs the same three ids — the same class of coordination as
  `produced_since`.

- **Key uniqueness now resolves to one rule id, `duplicate_key`, instead of a spelling derived
  from the contract's grain.** The derived id (`duplicate_<grain columns>`, falling back to
  `duplicate_grain`) reproduced whatever a contract happened to call its own key rule, so the id
  a failing test named changed from table to table: two contracts over the same data could not be
  read against each other, and a reader who learned the rule once had to learn it again next door.
  `constant_within` keeps its per-column derivation — there the column is what the rule is about.
  **Default change.** A contract that declares the derived spelling and not `duplicate_key` now
  has its key test counted among the tests under undeclared rules. To keep the old id, set it in
  the mapping: `rule_ids: {key_unique: <the contract's spelling>}`. The shipped
  `examples/contract_mapping` mapping does exactly that, because its contract is vendored
  byte-identical to upstream and is not edited here. No signature or export changes.

- **A contract whose `scope` is the word `none` now reads as having no scope, rather than as a
  column called `none`.** YAML reads that word as a string — only `null`, `~` and an empty value
  are nulls — so such a document arrived as a column name and the load refused because nothing
  produces a column called that: a refusal naming something the operator never wrote. The word is
  read case-insensitively, and a blank scope now reads as absent too, so `None` is the one
  representation of absence. Deliberately **only** `scope`: a `none` in `period.column` or
  `status_period` still means what the document said and still fails loudly, because silently
  dropping a period a reader filters on is worse than a refusal. No existing signature, export or
  default changes; the only documents whose behaviour changes are ones that previously failed the
  load. A contract whose scope column is genuinely called `none` can no longer say so.

### Fixed

- **`<prefix>ingest_runs.error_digest` on the SystemLink kind digested the wrong exception, so two
  runs of one identical failure never matched.** The wrapper digested `str(failure)` — the
  exception dlt hands over, whose message embeds a per-run load id — so the column was different
  on every run and could not do the one job it exists for: letting two rows recording the same
  failure be recognised as the same failure. The shared `ingest_runs.error_digest` had already
  been corrected for this; the SystemLink wrapper kept a local copy of the old form.

  It now digests the exception the row **names**. `error_type` here deliberately reports the
  engine's own error from the cause chain rather than the innermost one, so the two are derived
  from one function (`_recorded_error`); deriving them separately is how a row ends up describing
  two different exceptions. New helper `ingest_runs.message_digest(exc)` digests one chosen
  exception — additive, and `error_digest(failure)` is unchanged, now expressed through it.

  **Boundary, deliberately accepted:** digests written before this release are not comparable
  with digests written after it, for the same failure. The table is young and no deployment is
  grouping on this column yet; the alternative was keeping a column that could never match.

- **A Restate retry of a failed database login no longer locks the account out.**
  `ctx.run` retries whatever raises, and a failed login is not a free operation: every
  attempt spends one of the account's failed-login attempts, so an unbounded retry of a
  wrong password is itself what locks the account — and the lockout then takes down every
  other consumer of that account, including the ones whose password was right all along.
  Oracle's `FAILED_LOGIN_ATTEMPTS` defaults to 10, and sites that have tightened it are
  common.

  New module `dag_tools/restate_handlers/db_retry.py`, applied at the five `ctx.run` steps
  that open a database connection: `oracle_ack.mark_as_processed`,
  `oracle_control.write_mei_request` and `.signal_load_complete`, `api_sync.process_record`
  and `sap_induction`'s local-database update. The HTTP steps beside them are untouched —
  they connect to nothing and retrying them costs nothing but time.

  Two mechanisms, both needed. **Classification** makes a recognised failure terminal on its
  *first* attempt, so a wrong password causes one login attempt rather than a loop. **A retry
  bound** (`max_attempts=3`, under the default threshold with room to spare) is the backstop
  a code list cannot be: an authentication error nothing recognises would still loop forever
  without it. The classifier reads `str(exc)` and so imports no driver — `oracledb` and
  `pyodbc` both put the vendor's code in the exception text, and SQLAlchemy repeats it
  because it wraps and quotes the DBAPI error.

  **Changed behaviour at the call site:** a classified failure now surfaces as
  `restate.TerminalError` rather than the driver's own exception, because that is what stops
  Restate retrying. Its message carries the code and a fixed sentence and **nothing** out of
  `str(exc)` — a connection error quotes the connect identifier and sometimes the account
  name, and a `TerminalError`'s message travels into the Restate journal and back to the
  caller. The original is kept as `__cause__`, where the worker's log already had it. A
  failure the classifier does not recognise is re-raised unchanged and merely bounded.

  Absent credentials are terminal too, and the new `db_retry.MissingCredentials` replaces the
  bare `ValueError` the handlers raised for them. It is a **`ValueError` subclass**, so
  anything catching `ValueError` keeps working. The reason it is terminal is the same reason
  the `_connect` docstring needed correcting: that docstring claimed reading the environment
  per call meant "a rotated secret should take effect on the next invocation, not the next
  pod restart", which is not true of a secret delivered as an environment variable —
  `os.environ` is populated once, when the process starts. That is how a worker ends up still
  presenting the old password while the rest of the deployment has the new one, and then
  retrying it until the account locks. A secret that really updates in place has to arrive as
  a *mounted file* and be read from that file.

  Tunable without a release: `DAGTOOLS_DB_MAX_ATTEMPTS` and `DAGTOOLS_DB_MAX_RETRY_SECONDS`.
  A value of zero, a negative number or anything unreadable falls back to the default rather
  than removing the bound — unbounded is the state this change exists to leave.

- **`oracle_control.build_request_rows` de-duplicates on the whole row, not on the
  identifier.** **This changes a default.** Two rows sharing an identifier — the same item at
  two versions — were collapsed to one, and the collapse was silent: no error, no warning and
  no count, so the first place the loss could be noticed was in the output. Two such rows are
  two different requests, and dropping the second is not a saving but a wrong answer. The
  comparison is now over the whole row, and it runs *after* the rows are squared up to a
  common column set, so a row that merely omits a column the others carry is compared as the
  row it becomes rather than as a distinct one.

  Uniform input is unaffected: an exact repeat still collapses, which is the saving the old
  behaviour was reaching for. The old behaviour is not restorable by configuration and
  deliberately so — a caller that wants one row per identifier should pick which one it wants
  before calling, rather than have the library drop whichever happened to arrive second.

- **A `duckdb:///absolute/path` dev destination resolves to an absolute path again.**
  `dag_tools.dlt_dev`'s `--destination` resolution stripped every leading slash, so on
  POSIX the absolute spelling the refusal message itself offers came back relative: a dev
  run landed a DuckDB file beside the current directory and reported success against the
  wrong one. The two meanings of that slash are now told apart -- before a drive letter it
  is the URL's separator and goes, otherwise it is the first character of the path and
  stays -- which is why Windows never saw the bug. The existing coverage asserted only
  that a spec resolved to something, so the path itself is now pinned.
- **The `mfg_trace` contract template spells its key-uniqueness rule `duplicate_key`**, the word
  the plan already uses for that refusal kind, instead of `key_not_unique`. Template and planning
  documents only — no governed contract and no library vocabulary changes. Note that neither
  spelling is an id this library's key-uniqueness test resolves to (it derives
  `duplicate_<grain>` and falls back to `duplicate_grain`), so those tests still land under an
  undeclared rule until a mapping overrides `rule_ids.key_unique` or the document also declares
  the generic id.

## 0.15.0 — 2026-11-14

### Fixed

- **An `observe`-posture refusal is now logged by the name of the reason it was actually
  refused for.** `IDENTITY_WOULD` reports what `enforce` *would* have done, which is
  `_decided`'s answer — and `_decided` cannot produce `no_principal`. That reason is minted by
  the observe arm of `resolve_principal`, after the line has already been emitted, and the route
  logs nothing when it refuses (it raises). So a request refused for naming no principal reached
  the caller as a 401 saying `no_principal` while its one log line named a *different* reason,
  usually `no_subject`. A log describing a decision that was not made is worse than one with a
  gap in it: the gap is visible.

  `observe` now emits an additional `IDENTITY_REFUSED` line, at WARNING, naming the refusal that
  was actually made. `IDENTITY_WOULD`'s contract is **unchanged** — it still answers "what
  happens when the posture flips", and the two lines naming different reasons for one request is
  correct, not a disagreement. `enforce` is unaffected: there the refusal is one decision and
  `IDENTITY_AUDIT` already carries it, so no second line is emitted. No signature, export,
  default, status code or response body changes.

### Added

- **A `systemlink_test_monitor` source kind** for `DltPipelineComponent`: a read-only, incremental
  (known-ids) and resumable-backfill load of SystemLink Test Monitor results and steps, with an
  `ingest_runs` table and three asset checks. Selected only by `source_config.type`; no existing
  YAML, signature, export or default changes. Its schedule targets `<pipeline>_incremental`.
  `operator` and `table_prefix` are required for this kind. Settings the server decides
  (`limits.page_size`, `incremental.order_by`, `limits.step_filter`, ...) ship as conservative
  defaults a deployment overrides in its own YAML. `resolve_platform` gains a `VENDOR_PLATFORMS` table consulted
  after `SOURCE_TYPE_PLATFORMS`; `PRODUCER_ALIASES` is unchanged.
- **A source-kind seam in `DltPipelineComponent`** (`dag_tools.asset_wrappers.source_kinds`).
  A registered `source_config.type` selects a kind that owns validation, unit preparation,
  source building and any extra definitions. **No existing YAML changes meaning**: a missing
  `type`, `sql_database`, `postgres` or `duckdb` resolves silently to the legacy path, which
  delegates to the unchanged `_prepare_units` / `build_dlt_source`. Any other unregistered value
  also resolves to legacy, with one WARNING per value. The one new refusal is a near miss of a
  registered non-legacy kind, and none ships yet. `instantiate_assets` gains a trailing optional
  `kind=None`; no other signature, export or default changes.
- **A per-pipeline `schedule:` block** (`cron`, `enabled`, `timezone`). It builds
  `<pipeline>_job` over exactly that pipeline's asset keys and `<pipeline>_schedule`, which
  starts **STOPPED** unless `enabled: true` and skips a tick while a run of its job is queued or
  in progress. A malformed block, or a schedule on a pipeline that produced no assets, fails the
  load. The skip guard filters by job name, so two code locations defining a pipeline with the
  same name hold each other's ticks.
- **Refusals are counted by reason name, in two separate populations**
  (`dag_tools.central_gateway.refusal_gauge`), served on `/health` under a new
  `refusal_reasons` key. `would_refuse` is what `enforce` would have refused with the request
  **served anyway** — the migration-readiness number, broken out by what breaks. `did_refuse` is
  what the gateway actually refused, where the caller got a 4xx. Under `observe` only
  `no_principal` can appear in `did_refuse`; under `enforce` the two are one decision, so a
  refusal counts in both. They are never summed: one number would report refusals for requests
  that were served, or the reverse.

  Every reason is present at 0 from start-up, and the vocabulary is installed by `identity` from
  the mapping that already gives each reason its status code (`identity.REASONS`), so a reason
  added there is counted the day it is added rather than the day it is first hit. `observed`
  rides beside the counts as the discriminator between a quiet gateway and a dark gauge.
  Counts are per process and since start-up; nothing persists or aggregates.

  **It refuses nothing.** The counter runs in its own `try/except`, separate from the log line's,
  so neither instrument can silence the other, and `/health` answers `null` for a misbehaving
  counter rather than 500ing and taking the pod out. No signature, export or default changes;
  `/health` gains one key and changes none.


### Changed

- **The vendored EV contract is re-vendored from its governed copy**
  (`examples/contract_mapping/contracts/ev_fixture.yaml`), which has gained one rule id:
  `varies_within_scope`, the scope-level case of a broken `constant_within` that
  `varies_within_path` states at path level. The refusal fixture
  (`dag_tools.user_deployment.demo_ev_refusal`) gains the matching planted case and scope, so
  every rule in the document still has exactly one case. A reader that enumerates the contract's
  rule ids sees one more id; no signature, export or default changes.

## 0.14.0 — 2026-11-10

### Added

- **An instrument on the gateway that counts reads recorded against nobody.**
  `dag_tools.central_gateway.principal_gauge` measures, per issued ticket, whether the subject
  the read was *recorded* for is the subject the authorization decision was *made* for. **It
  refuses nothing and changes no request**: no signature, export or default changes, no header
  is read differently, and a defect in the gauge degrades to a warning while the request
  proceeds exactly as before.

  It exists because the two subjects *were* resolved separately and, under the observe posture,
  disagreed. The gate resolved the originator header and fell back to the token's own claim;
  the recorded subject — the one in the broker payload and in `TICKET_ISSUED`, which agree with
  each other by construction — resolved the header with no fallback. So a request carrying a
  subject-bearing token and no `X-Originator-Email` / `on_behalf_of` header was authorized for
  that principal and recorded as nobody: the broker was handed a null subject and the issue line
  printed `subject=-`. Under `enforce` both read the verified decision and the question did not
  arise.

  That shape is not an edge case. It is the subject-source gauge's `token-claim` bucket — the
  one that gauge documents as the *healthy* shape — so the healthiest way for identity to
  arrive is the one way the record of the read names nobody, and every other signal on such a
  request is green. Nothing flagged it.

  **The divergence it measured is closed in this same release** — see the one-resolution entry
  under *Changed* — and the gauge stays, because its counts are the only standing evidence that
  the closure holds. `unnamed` and `divergent` are now states nothing on the request path should
  be able to produce, and an instrument retired the moment its finding is fixed is how the next
  one arrives unseen.

  The fix was not free to apply unobserved, which is why the measurement shipped first: the
  recorded subject is encoded by a `mint-role` backend into a role's GRANTs and ROW POLICY, so
  sending a subject where `null` went before changes what a credential grants, for callers nobody
  had enumerated; and the subject available to fall back on was read from an *unverified* token,
  which is a defensible thing to log and a different thing to authorize a credential against.
  Both are answered in the same release: the fallback is gone rather than widened, so no
  credential is minted for a subject nothing established.

  Buckets are logged as `principal-record: record=<bucket>`: `named`, `unnamed` (the finding),
  `divergent` (should be unreachable, and worse than `unnamed` if it ever appears),
  `undecided`, and `unreadable` — the last being a request the upstream gauge could not read,
  **never counted as clean**, because zero-because-silent and zero-because-clean are the two
  states an instrument exists to separate. The gauge announces itself at startup for the same
  reason. `unnamed`, `divergent` and `unreadable` each also emit a WARNING naming the urn and
  no principal and no credential; the ticket id is on the `TICKET_ISSUED` line.

  The counts are also served on `/health` as `principal_record`, the way `telemetry_misses` is in
  the agent. Every bucket is always present even at zero, and `observed` rides beside them as the
  discriminator: a dict of zeros from a gateway nothing has asked to read and one from a gateway
  serving clean reads are otherwise the same bytes. `/health` still answers if the counter
  misbehaves — `principal_record` comes back `null`, the status stays `ok`, and a warning names
  the exception type. **No existing `/health` key changes.**

- **The gateway's `enforce` posture now verifies the issuer against an accepted *list* and the
  audience against one.** Two new env vars, read by `dag_tools.central_gateway.identity`:

  - `GATEWAY_JWT_ISSUERS` — comma-separated issuers this gateway accepts.
  - `GATEWAY_JWT_AUDIENCES` — comma-separated audiences this gateway accepts.

  **Neither has a default and an empty list refuses every token**, reported as
  `verification_unconfigured` (503). That state is reachable on purpose: a built-in value would
  be worse than a wrong one, because it would make the rule unobservable. The singular
  `GATEWAY_JWT_ISSUER` / `GATEWAY_JWT_AUDIENCE` still work and are read as **one entry of the
  same list**, so a deployment that set them keeps working and there is never a second
  resolution to disagree with the first.

  The issuer is a list because one provider is commonly reachable under more than one name. A
  token carries the issuer it was minted with, so a provider's in-cluster service name is a
  second accepted **entry** rather than a rewrite of a proven claim. A signature-valid token
  naming an unlisted issuer is refused as `issuer_not_accepted` (401) — a distinct reason, with
  a WARNING naming the rejected issuer and the var to list it in, because `token_invalid` would
  send an operator looking at keys and clocks when the token is fine.

  `identity.announce()` now reports `issuers=<n> audiences=<n> enforce_ready=yes|no` and, when
  it is `no`, the names of the unset vars. Counts and env var names only, never values:
  `issuers=0` is a gateway that refuses every token, and that is the one state which otherwise
  looks exactly like a quiet one.

### Changed

- **One function now resolves the principal, and both the authorization decision and the record
  of the read use its answer.** `identity.resolve_principal` is the single answer to "who does
  this request read as": `check_topaz_authz` is handed that answer and decodes nothing itself,
  and the broker payload and the `TICKET_ISSUED` line name the same principal by construction.
  There were two resolutions before, and they could only agree by coincidence — which they
  mostly did, which is why the divergence ran unnoticed and had to be measured before it could
  be believed (the principal-record gauge, above, is what measured it).

  **A token's claim is a principal only if this gateway verified the token** — signature, then
  the issuer against the accepted list, then the audience, from served values, with an empty list
  refusing everything. An unverified token names nobody, and **a request that names nobody is now
  refused `no_principal` (401) before the authorizer and before the broker**: no ticket is minted
  and no role is minted for a subject nothing established. Previously such a request was
  authorized for the claim the token asserted and recorded against nobody.

  **This changes `observe`, the default posture, in exactly that one way, and there is no flag
  back** — a deployment wanting the old reading of those requests does not have one, because the
  old reading was the defect. The `X-Originator-Email` / `on_behalf_of` header path is untouched:
  it still wins, is still claim-agnostic, and still does not care whether the token verified,
  which is the path every reader rides today. A request that names a principal is unaffected
  under either posture.

  **A defect in the resolution now refuses under `observe` too** (`verification_error`, 503);
  observe previously warned and served. Failing closed is safe here precisely because the
  resolution reports its refusals as *reasons* rather than as exceptions — an unconfigured
  verifier and an unreachable JWKS both come back as a decision an operator can read — so an
  exception out of it is a defect in the resolution itself, and a resolution that cannot say who
  a request reads as must not let the read proceed under a guess. The evidence line is the other
  way round and stays that way: a failure emitting it is swallowed and the request proceeds,
  because an instrument may not break what it measures.

  The two pins written deliberately red — the gauge module's own, and the matrix arm that pinned
  `"subject": null` as the behaviour of a token-only request — are flipped in the same change,
  and a new structural pin asserts the shape rather than the outcome: the gate reads nothing off
  the token, the route resolves once and emits no evidence line of its own, and one request
  verifies the token once. The behavioural seal can be satisfied by accident, since two
  resolutions agree most of the time.

- **Under `enforce`, a token with no `aud` claim, or an `aud` outside the accepted list, is now
  refused** (`token_invalid`, 401), and a gateway with no accepted audience configured refuses
  every token (`verification_unconfigured`, 503). Previously the audience was not verified at
  all. **This also reaches the internal doors** (`INTERNAL_DOOR_POSTURE=enforce`), which share
  the one verification: the mesh service token needs an audience the list accepts — in
  Keycloak, an audience mapper on the `client_credentials` client. There is deliberately no
  per-caller exemption, because a second verification is a second answer and two answers that
  can disagree is the defect being closed. **`observe` (the default posture) is unchanged** and
  refuses nothing; a deployment not running `enforce` is unaffected.

- A GitHub Release now attaches the wheel and the sdist by name rather than globbing `dist/*`.
  `uv build` also writes `dist/.gitignore`, a release asset's name may not begin with a dot, so
  the API renamed it and every release from v0.10.0 to v0.13.0 carries a stray 1-byte
  `default.gitignore`. Nothing broke; the only reader it misled was a human deciding what to
  download. Naming the two patterns also makes `fail_on_unmatched_files` mean what it says —
  against `dist/*` the `.gitignore` alone satisfied it, so a build that produced no sdist would
  have published a wheel-only release.

- `test_the_gateway_does_not_BRANCH_on_the_gauge` now measures what it always stood for.
  It forbade *assigning* the subject-source gauge's reading, as a proxy for not branching on
  it; the principal-record gauge is built out of that reading, so the proxy stopped fitting.
  It now asserts no name bound from the gauge appears in a condition, comparison, `return` or
  `raise` — which also catches a branch written through an alias, something the old form could
  never have seen.

## 0.13.0 — 2026-11-09

### Added

- **The deployment now carries rows a governed read is supposed to REJECT.** The demo surface
  gains `dag_tools.user_deployment.demo_ev_refusal` — three assets holding one planted error
  per rule the shipped EV contract declares, each addressed by its own synthetic program, plus
  a clean control program in the same asset. **No existing signature, export or default
  changes**; `mesh_demo_assets.build_mesh_demo_io_manager()` is a new export that holds the
  IO-manager construction `build_demo_defs()` was already doing inline, and the new surface is
  merged only under `DAG_TOOLS_DEMO_MODE`, so a deployment with the toggle off is byte-for-byte
  what it was.

  The existing `ev_fixture` is what a read should *accept*. Nothing deployed was what it should
  *refuse*, which meant every refusal path a governed read has existed only in the reader's own
  unit tests, over frames that reader had built itself — a reader could agree with itself about
  a defect no producer is able to emit, and a refusal that fires for the wrong rule looks
  exactly like one that fires for the right one. The planted rows travel the real
  CSV -> polars -> parquet -> IO-manager path, so a planted null arrives as a null and a planted
  NaN as a NaN, and each case is isolated to one rule: a frame carrying two violations proves
  nothing, because a reader refusing on the first never reaches the second.

  Two of the rules cannot be planted in a program's rows at all — a column's absence and a
  column's type are properties of the frame, not of a row — so those get an asset each. One is
  not a producer defect in the first place: the contract says the dataset may hold other
  programs' rows and that a read which kept them forgot its filter, so that case is the asset
  holding every program at once. The checks live in `dag_tools_tests/test_demo_ev_refusal.py`
  and are driven off the contract document, so a rule added there fails the fixture until a
  case for it is planted.

- **A routing ticket now says which read it is, and over what version of the data.**
  Every ticket the broker issues carries `ticket_id`, `issued_at`, `as_of` and
  `as_of_source`; `dag_tools.cortex_data.client.CortexDataClient` gains
  `get_dataframe_with_ticket(urn)`, which returns the frame **and** a receipt for the read;
  and the gateway logs a `TICKET_ISSUED` line naming the ticket id against the principal it
  authorized for. **No existing signature, export or default changes** — `get_dataframe(urn)`
  still returns a bare `LazyFrame` and now delegates to the new method, and a consumer that
  ignores the new keys is unaffected.

  Two things were impossible before. A read could not be **referred to**: the gateway logged
  its decision and the broker logged its minting, and nothing joined either to the frame a
  consumer ended up holding, so "which read was this?" — the question an audit, a complaint
  and a bill all begin with — had no answer. And a frame could not be **pinned to a version**:
  two agents reading a dataset that is being rewritten underneath them legitimately disagree,
  and neither could say which version it read.

  **`as_of` is the data's version; `issued_at` is the time we looked.** They are never the same
  field, and an absent `as_of` is never filled in with the issue time — the tempting
  substitution, because it makes every ticket look complete, and the one that would make the
  field worthless: a reader could no longer tell a version from a clock reading, and would have
  to assume the worst of every ticket including the ones carrying a real version. An absent
  `as_of` instead carries `as_of_unavailable` (a reason) and is **counted per backend on
  `/health`**, beside the ADR-0044 exposure numbers and for the same reason. The same house
  rule as `warehouse_source.observe.read_as_of`: a version is carried exactly as the source
  wrote it, because reformatting makes two equal watermarks look different.

  `as_of_source` distinguishes a version read **at authorize** from one the producer
  **advertised at load**. The distinction is load-bearing rather than decorative: advertised
  coordinates are read once at broker startup and live in `LOCAL_ASSETS` for the process
  lifetime, so an advertised version describes the dataset as it was when that pod booted.
  `ticket_identity.AS_OF_READERS` is the per-backend table that reads a current version, and it
  **ships empty** — reading a Delta or Iceberg version means real IO against a real store,
  which nothing here can exercise yet — so until a backend gets a row, `as_of` comes only from
  what a producer advertised, labelled as such and counted when absent. Registering a reader is
  `ticket_identity.register_as_of_reader(source_type, reader)`; a reader that raises degrades to
  an absent `as_of` and never fails a ticket, because an as-of is metadata about the read while
  a credential **is** the read.

  The consumer's receipt is an **allowlist** (`client.TICKET_RECEIPT_FIELDS`), not "the ticket
  minus credentials": it is meant to be kept, printed beside an answer and pasted into a ticket,
  so a denylist would start publishing the day a ticket gains a secret-shaped field.
  `physical_uri` is deliberately left off it — a presigned URI is a credential wearing a path.

  Both halves are additive across a rollout: the identity is the broker's to mint, so a gateway
  talking to a broker that has not been upgraded logs `ticket_id=-` and serves the read, and the
  client's receipt keeps one shape (the keys present, as `None`) whatever it is talking to.

## 0.12.0 — 2026-11-07

### Added

- **Classification propagation (ADR-0064 steps 4b/4c), as a pure engine.**
  `dag_tools.warehouse_source.propagate` composes a derived column's label
  from the source columns it read: column lineage in, one decision per output
  column out, with no Dagster, no catalog and no warehouse. A column with no
  declared lineage falls back to the table max rather than to nothing.
- **`ClassificationPropagationComponent`** — the YAML surface over that
  engine, and a new export `dag_tools.ClassificationPropagationComponent`. It
  builds **one sensor and no assets**: for each derived dataset it watches,
  every new materialization is read for its `dagster/column_lineage`, each
  output column's label is composed from the source columns that column came
  from, and the result is published to the catalog against the dataset's own
  physical URN (a `dagster` one is refused) and recorded against the asset as
  an observation. What *builds* the derived table is the deployment's own
  business; this component neither owns nor materializes it. Published as two
  **patch** aspects — `datasetProperties` and `editableSchemaMetadata`, the
  latter removing every vocabulary term it does not set, since add-only would
  leave a stricter term behind and void a downgrade. The sensor ships
  **stopped**, re-reads the dimensions document every tick, isolates one
  dataset's failure from the others, and retries a failing dataset on later
  ticks without re-materializing it. `dry_run` composes and records everything
  and emits nothing. Chained propagation — a derived dataset as another's
  source — is not supported. Which upstreams carry labels is declared per
  dataset, not inferred from the asset graph.
- **Source-side label lookups read the observation log as well as the
  materialization log.** A step-4a source is an observable source asset, so
  observing it emits an `AssetObservation` and never a materialization: a
  materializations-only lookup refused every real 4a source with "publishes no
  label set", a wiring failure wearing a labelling failure's words. Found by
  building the example, not by review.
- **`examples/warehouse_source` now runs both halves end to end** against
  sqlite with no catalog and no credentials: the labelled source, plus a
  derived table whose three columns show composition from column lineage,
  composition followed by a declared downgrade, and the table-max fallback.
- **The classification dimensions document declares a `type:` per dimension**
  — `hierarchical`, `permissive_set` (a reader holds at least one of the
  label's values), `restrictive_set` (holds all of them) or `exclusionary`
  (holds none) — following ADR-0064's 2026-11-06 amendment aligning it to
  OpenDDIL ADR-0055. Composition is each type's own: `max` on the ladder,
  union on a restrictive or exclusionary set, and **intersection** on a
  permissive one, since a wider permissive set admits more readers. A
  dimension that declares no type is a restrictive set, which is exactly what
  every unordered dimension already meant, so a document already mounted
  means today what it meant yesterday.
- **Downgrade declarations.** No downgrade is automatic: a standing one is a
  declared rule carrying a named owner and a reason, and each application
  records the rule, the owner, the reason and both the derived and the
  published label. A rule that names no owner, gives no reason, aims at a
  column the asset does not produce, tightens any dimension or changes
  nothing is refused rather than recorded.

- **OTel -> API sync: a concurrency cap and a bounded retry.** New optional `api:` fields
  `max_concurrency`, `max_attempts` and `max_retry_seconds` (mapping.yaml or component.yaml;
  the component wins). `max_concurrency` limits in-flight requests per worker process, per
  `base_url`, so the effective cap is `max_concurrency x worker replicas`. The wait for a permit
  is inside the durable step, so a replay never waits. The retry bound turns an exhausted call
  into a recorded `FAILED` plan (plan hash withheld, delivered calls banked) rather than an
  invocation that retries forever. Each worker thread now keeps one `requests.Session`, so
  connections are reused. **The cap and the bound need the new worker image**; an older worker
  ignores the fields and behaves as before. **No default changed** for the library: with none of
  the fields set, requests and retries behave exactly as they did. **One chart default
  changed:** `restateWorker.apiCallPlan.abortTimeoutSeconds` is now `3600` (Restate's own
  default is 600), exported as `API_CALL_PLAN_ABORT_TIMEOUT_SECONDS`. To get the old behaviour
  back, set it to `null`. `restateWorker.apiCallPlan.inactivityTimeoutSeconds` defaults to
  `null` (Restate's default). Setting either needs Restate 1.6 or later (discovery v3).

- **Contract mapping — `ContractMappingComponent`.** A data contract plus a source schema in,
  the dbt model that satisfies the contract and the tests that prove it still does out. New pure
  module `dag_tools.contract_mapping` (no Dagster, no dbt, no IO: documents in as dicts, a
  `MappingPlan` out), new export `dag_tools.ContractMappingComponent`. The same plan also runs
  over Python rows (`apply_to_rows` / `check_rows`), which is how a mapping is proven with no
  warehouse. Runnable example with no warehouse, no dbt project and no credentials:
  `examples/contract_mapping`.

  **With a file contract the whole plan is built at the code location load.** A mapping that
  reads a column the source does not have, drops a column a governed read selects (required,
  grain or scope), or disagrees with the contract about write cadence fails there — not in a run
  an hour later. A **served** contract (iagent's JSON) is fetched at materialization instead,
  because a code location must not fail to load because a service is down; set
  `expect_contract_id` there, since what arrives is not under the operator's control and a
  service that starts serving a different document would otherwise silently re-point the
  mapping.

  The line between a refusal and a note is whether the emitted artifact would be **wrong**. A
  test that could not be written — the contract names its period calendar rather than listing
  it, no `warehouse_types`, no `non_finite_predicate` — is a note on the materialization, and
  **nothing is guessed to fill the gap**: no default warehouse type, no default cast, no default
  non-finite predicate, no inferred calendar. `config.contract.enforced` is emitted only when
  every column has a declared type.

  The **asset of record is the physical platform's dataset URN**, from the contract, never a
  `dagster` platform URN; the source table's URN and the Dagster asset attach as lineage.

  One hazard worth knowing before shipping a scaled integer column: the row route **refuses** a
  scaled value that is not whole, while a SQL `cast` to an integer type **rounds** in most
  dialects. The cast is your own SQL from `cast_templates` and this library owns no dialect, so
  this is documented rather than papered over — if silent rounding is unacceptable, the cast is
  where the check goes.

  `prune` is off by default: the component writes into a directory it does not own, and deleting
  a test someone wrote by hand is worse than leaving a stale one. With `prune: true` only files
  named `<model>__...` are ever removed.

  Verified on `dagster==1.10.19` as well as current — the whole test module set runs identically
  on both, same plan hash, and the example loads and materializes on both.

- **Q2 IO round-trip probe.** `dagtools qual synthetic` generates a probe per RUNNABLE
  class; `dagtools qual run` runs it after the Q2 pass, loading the representative's output
  through its real IO manager and recording type and columns. It writes nothing. New
  `RunRecord.partition_key` / `probe_metadata` and `ProbeManifest.roundtrip_probes`
  (additive; schema bumps). `qual probes status` counts missing round-trip assets.

- **`dagtools qual stage` materializes the upstreams Q2 reads, in runs of its own.** (#18)
  Q2 launches a representative alone, and Dagster treats an unmaterialized upstream as a
  *loaded input* whose output must already exist in the IO manager — so a representative whose
  upstreams are computed rather than external had nothing to read. `dag_tools.qual.stage` plans
  those upstreams, launches them in dependency order (one run per partition group, since a run
  cannot mix partition definitions), and records the result in a slot of its own at
  `<side>/stage/`. A failed group skips only the groups that depend on it; a cross-group cycle
  is reported rather than launched. Staging is per side, so re-run it after the candidate
  upgrade.

  **Q2 itself is unchanged.** Its selection stays the representative alone, and `StageRecord` is
  not a `RunRecord`, so Q6's diff has nothing to key it on — Q6 records `stage_by_side` and
  never compares it. `qual run` warns when required representatives exist and stage has not
  passed for the current selection hash. Unlike Q2, an empty `launch_info` or a declared but
  unresolved `staging_overrides` pointer refuses to launch rather than degrading: staged outputs
  landing in the wrong place would bank a qualification of the wrong deployment.

- **Probe IO managers take constructor config from the manifest.** (#4) A new `probes` block,
  written by `dagtools qual init --probe-config`, supplies kwargs per IO manager FQN — so a
  probe for an IO manager that takes arguments can now PASS. Previously only a no-arg IO manager
  could, which is why synthetic coverage needed `--accept-synthetic-coverage-missing`
  indefinitely. Keyed by FQN rather than `class_hash`, because class hashes change on every
  re-survey; `io_manager_config_by_class` is the narrow override and wins. A `{env: VAR}` value
  renders as `os.environ["VAR"]` in the generated probe and is **never resolved at generation
  time** — probe source is published to the registry and written under `~/.dagtools/quals/`, so
  a resolved value would commit a credential to both. The manifest records kwarg names, never
  values. With no config the generated source is byte-identical to before.

- **A class's other resources can be bound into its probe, opt-in per resource FQN.** (#5)
  Resource keys now travel key -> FQN on `ClassMember.resource_classes` ->
  `Representative.resource_classes` (class matrix schema 3); the class key still discards them,
  so a hash stays stable across repos that name the same resource differently.
  `probes.resource_config` (keyed by resource FQN, `{}` for a no-arg construct) is the opt-in: a
  resource with no entry is not bound, and is named in the bundle's notes. Binding everything
  automatically could regress a probe that passes today — a resource that connects in
  `setup_for_execution` really connects — and a self-inflicted coverage regression is
  indistinguishable from a real Q6 finding. Each resource is constructed in its own
  `try`/`except`, so one that fails is left out of `Definitions` instead of taking the probe
  location down. The probe proves import, construct and availability on the context, not backend
  behaviour. With no entries the generated source is byte-identical to before.

- **Warehouse source — `WarehouseSourceComponent`.** One labelled source dataset per
  component instance, published as a Dagster **observable source asset**: no data is moved,
  and the observation records a row count, an order-sensitive schema hash and an optional
  as-of watermark. The catalog payload carries a classification label per column, the owner,
  the access mode (`brokered` / `passthrough`) and a `classification_origin` property. New
  pure module `dag_tools.warehouse_source` (the dimensions document, the label algebra, the
  observation plan and the catalog payload — no Dagster, no DataHub, no SQLAlchemy, no dlt),
  new export `dag_tools.WarehouseSourceComponent`. Runnable example against sqlite with no
  credentials and no catalog: `examples/warehouse_source`. **Nothing is removed or renamed;
  no existing signature, export or default changes.**

  **The asset of record is the physical platform's dataset URN.** A `dagster` platform URN is
  refused at the code-location load, and the Dagster asset is attached to the physical dataset
  as lineage in the fabric read off that URN — so a broker authorizing a read and a catalog
  describing it name one object.

  Column labels are `{dimension: values}` and are validated against the **deployment's**
  mounted classification document — env `DAGTOOLS_CLASSIFICATION_LEVELS`, default
  `/etc/dagtools/classification/levels.yaml`, top-level key `classification_dimensions`. This
  library ships no such file and names no dimension and no value, not even as a default; the
  hierarchical dimension is discovered from the document's `hierarchical` flag, takes exactly
  one value, and is required on every label that exists. A column with **no** label is
  published most restrictive in every dimension and counted as `defaulted_columns` — deny by
  default, so an incomplete list under-serves rather than over-serves — while a labelled
  column the source no longer has fails loudly instead of being defaulted. The document is
  read again **at materialization**: if it is absent then, the run fails and names the path,
  but the code location still loads, so a missing ConfigMap cannot take the location's other
  assets down with it.

  Reads go through the tagged warehouse resource named by `resource_key`, via a new
  `fetch_columns(statement)` seam on `TaggedWarehouseResource` / `BoundWarehouse` —
  **additive**, alongside the unchanged `fetch_rows`. It exists because an empty table yields
  no rows to read column names off, so names taken from a row would report a source with zero
  columns. A schema read is refused at the same chokepoint if it cannot carry its tag.

  Two deliberate differences from `CustomDbtProjectComponent`'s DataHub publishing: **a
  catalog failure fails the materialization** (here the publish is the deliverable, not a
  side effect of a build worth keeping), and **no `schemaMetadata` aspect is emitted**,
  because only column names were read. Use `dry_run: true`, or omit `catalog.server`, to see
  the exact payload with no server.

  Two Dagster facts worth knowing if you build on this: an observe function is called with
  resources only, so an observable source asset can take **no run config** (a `config:`
  parameter raises `TypeError` at run time, not at definition time); and source assets are
  **excluded from `AssetSelection.all()`**, so a job built that way runs zero steps and still
  reports success — name the keys. Both measured on `dagster==1.10.19` and current; the
  example loads and materializes on both.

  Downstream label propagation (`max` on the hierarchical dimension, union on the rest) is
  not in this release.

- **Tagged warehouse resource — `TaggedWarehouseComponent`.** A warehouse resource that
  sets a query tag of `{principal, asset_key, run_id}` on every query it sends, so the read
  audit below can explain the read. `principal` is `pipeline:<name>` or the authz_id the
  gateway verified for a read made on someone's behalf. **A query it cannot attribute is not
  sent** — it raises rather than issuing an untagged read, and the refusal happens before
  the connection is resolved. New module `dag_tools.resources.warehouse`, new pure module
  `dag_tools.audit.warehouse` (how the tag travels, decided as data), new export
  `dag_tools.TaggedWarehouseComponent`. Runnable example with no warehouse and no credentials:
  `examples/tagged_warehouse`.

  This library ships **no tag dialect and guesses none**. `placement: comment` puts the tag in
  the statement text; `placement: session` runs your own statement first with the tag bound as
  `:tag`, and a statement that does not bind it fails the code-location load rather than
  attributing every later read to nothing. The connection has **no environment fallback**:
  name a `dsn`, or a `drivername` with host/username/password/database. It is resolved to a URL
  during validation and never to an engine, so a typo fails the load and no driver is imported
  while a code location loads.

  A resource is not told which asset is reading it, so `fetch_rows` tags the run; call
  `for_asset(context)` for asset-key attribution or `for_user(authz_id)` for a brokered read.
  It drops in under `ReadAuditComponent` unchanged — same `fetch_rows(statement,
  parameters)` seam, named by `resource_key`.

  Verified on `dagster==1.10.19` as well as current — the example loads and materializes
  identically on both. Two things that only the floor run showed: the connection resolves
  through SQLAlchemy rather than `config_to_credentials`, because the latter imports `dlt` and
  `dlt` is an `orchestrator` extra (a base install could otherwise not resolve a connection at
  all); and environment references in a component file are spelled `{{ env('X') }}`, since the
  `{{ env.X }}` attribute form does not resolve on 1.10.19 and fails the whole code-location
  load.

  **No breaking change**: additive only. Nothing existing changes signature, export or default.
  `sqlalchemy` was already a declared dependency and every import of it is function-local.

- **Read audit — `ReadAuditComponent` and `dagtools audit`.** Reports which assets read which
  warehouse objects from the warehouse's own query history, and which reads no asset explains.
  Read-only: it issues one `SELECT` (or reads an export you already have) and writes a report;
  it grants nothing and changes nothing. New package `dag_tools.audit` (pure — imports neither
  Dagster nor `dag_tools.qual`), new export `dag_tools.ReadAuditComponent`, new CLI group
  `dagtools audit` with `statement` and `reads`. Runnable example that needs no warehouse and no
  credentials: `examples/read_audit`.

  Nothing in it names a relation, a column, a level or an identity — not even as a default. The
  five history column names and the relation are required fields on the resource topology,
  because a wrong default would audit the wrong column and report an empty window as a clean
  audit. Your names arrive through YAML and leave in the report.

  The component builds the statement and hands it to a resource as SQL plus bound parameters
  (`fetch_rows(statement, parameters)`); this library opens no connection and carries no driver
  dependency. Reads are attributed by query tag, then by correlation against a single-asset run
  window, and anything else is reported as `ambiguous` / `unattributed` / `not_a_pipeline` —
  stated in the headline gap *and* broken out by cause, since those three have different fixes.
  `coverage` is omitted rather than reported as `1.0` when nothing was read.

  **No breaking change**: additive only. Nothing existing changes signature, export or default.

  Verified on `dagster==1.10.19` as well as current — the example loads and materializes
  identically on both, and the component file deliberately stays inside `type:` + `attributes:`
  to keep it that way.

- **The earned-value fixture carries `status_period` and `eac_reported`.** (contract #275)
  `status_period` is a program figure like `program_bac`: the period the program is reported
  through, repeated identically on every row, so a reader takes it once per program. It is the
  column an as-of read selects on, and it is one of the periods the rows actually carry — a
  status period outside that calendar would make every as-of computation select nothing and the
  read would look empty rather than wrong.

  `eac_reported` is the estimate as it was stated at each period's status, and it is the one
  money column that belongs to the `(work_package, period)` row rather than to the work package.
  **It is a stock, not an amount**: it adds across work packages at one period and never across
  periods. Summed over the work packages at one period it is the program's estimate as reported
  then; summed over every row it comes to nothing meaningful while still reading as a plausible
  total. It is a column of its own rather than a time-phased `eac` precisely because `eac` must
  stay constant per work package for the readers that take it once per path — so `eac_reported`
  **varies down a work package's rows where `eac` cannot**, and a reader that takes it once per
  path is wrong. No invariant is written over it (none can be), so the fixture's own tests are
  what would catch a source holding it flat; at the status period it equals that work package's
  `eac`, and no reported estimate is below the cost booked through its period. `Int64`, like the
  other two completion figures.

  `bcws`, `bcwp` and `acwp` remain the only per-row amounts and the only ones a reader may sum.
  The fixture's other columns and types are unchanged. **An existing materialization does not
  gain the columns** — re-materialize `ev_fixture` to pick them up.

  `examples/contract_mapping` maps both (the contract declared them forward with
  `produced_since: null`; that is now set), so the mapping example again produces every column
  the fixture ships and the plan writes a constant-within test over `status_period`.

### Changed

- **A release tag now RENAMES the commit's image build instead of rebuilding it.** (#16)
  `v<X.Y.Z>` no longer runs the container build a second time: the tag job GETs the
  `:sha-<short>` manifest the branch build already pushed and PUTs **its own bytes** under
  `X.Y.Z` (and `X.Y`), so the release tag and the commit tag resolve to **one digest**.
  Before this, one commit had two digests and a deployment pinning the release pinned bytes no
  commit tag named — measured on `v0.11.0` against `sha-4924235`: different config blob and
  most layer blobs different. Nothing in this build is reproducible (every run resolves
  dependencies fresh), so a second build of one commit could never be the same image.
  **`:latest` is a master pointer and a tag no longer moves it.** A tag on a commit master
  never built now fails loudly rather than falling back to a build. This is the first release
  cut through that path.

### Fixed

- **A failed or timed-out poll no longer marks a run FAILED and launches a second one.** (#19)
  `poll_to_completion` raising — a timeout, a transport error, a non-terminal event-log read —
  says nothing about the run, which may still be executing. The representative now stays
  LAUNCHED with the error noted and the next invocation reconciles it. Marking it FAILED, as the
  runner did, let the next pass launch a second, concurrent run of the same representative. The
  one permanent case is a run id Dagster no longer has (`DagsterRunNotFoundError`, matched by
  GraphQL typename): that run will never finish, so it is FAILED and relaunched. Q2, the probe
  runner and `qual stage` all follow the rule. A probe left LAUNCHED counts as uncovered in Q6,
  not red, because nothing failed.

### Behaviour change

- **A RUNNABLE class with no round-trip coverage now blocks GO in `dagtools qual report`.**
  Previously Q6 gated only on the Q2 run and synthetic probes. It now also requires the Q2
  IO round-trip probe (above) to have PASSED on both sides with the same loaded type and
  columns. Existing qualifications that were GO will report NO_GO until the probes are
  generated and run. To get the old verdict back, pass `--accept-roundtrip-missing`, which
  excuses missing coverage only; a probe that failed on one side or loaded a different shape
  blocks regardless. To clear it: `dagtools qual synthetic`, deploy `dag-tools-probes`, then
  re-run `dagtools qual run` per side. Classes with no IO manager class, and dbt classes, are
  listed as not applicable and never block. Verdict schema 2 -> 3 (additive).

## 0.11.0 — 2026-11-04

**Tag repaired 2026-11-05 (UTC).** `v0.11.0` was first pushed at `cc915a5`, which is
0.10.0's tree, by operator error; the tag was deleted and re-pushed at `4924235`, the merge
that carries everything below. **Nothing consumed the first tag.** PyPI refused the upload
(`0.10.0` was already there under that content), so `0.11.0` on PyPI has only ever been built
from `4924235`. The container images are the part that did go out: the cancellation landed
after their push steps had finished, so `:0.11.0`, `:0.11` and `:latest` carried 0.10.0's tree
for about four minutes — 02:01:21 to 02:06:38 UTC — before the corrected tag's run replaced
every one of them. The replacement was confirmed by resolving each tag's digest against the
registry, not from the run's own status. **No deployment resolves those tag names**: the
sandbox pins these images by digest, so nothing running there could have pulled the wrong tree.
An install that leaves a dag-tools image's `tag` unset falls through to `:latest`, which the
first tag's run also pushed and the corrected run also replaced — if you pulled a dag-tools
image inside that window, re-pull.

### Added

- **The central gateway verifies the token before deciding who a request reads as.** (#6)
  A new identity module takes the subject of an authorize request from a verified token —
  signature, expiry and exact issuer — rather than from an unchecked header.
  `GATEWAY_IDENTITY_POSTURE` is **`observe` by default**, which changes no outcome and logs
  `IDENTITY_WOULD`; `enforce` refuses a header that disagrees with a user token's claim, and
  refuses a service naming a user unless the delegate seam lists it for the route. Both names are
  audited either way.
  The on-behalf-of header is spelled `on_behalf_of` on the wire. `X-Originator-Email` stays
  honoured everywhere it already was, and the client sends both and accepts `originator_email` as
  an alias, so **no caller has to move**. Note the delegate seam's default answers `False` until
  the policy-rail reader is wired: an *enforcing* gateway therefore refuses every delegation.

- **The two internal doors require a service token.** (#8)
  `POST /api/v1/internal/resolve` (domain broker) mints credentials and
  `POST /api/v1/internal/register` (central gateway) points a URN's route at a broker. Neither
  checked its caller. Each now wants a verified `svc:` token whose service is in that door's own
  list — `BROKER_RESOLVE_CALLERS` and `GATEWAY_REGISTER_CALLERS`, each comma-separated, **empty
  admitting nobody under enforce**. `INTERNAL_DOOR_POSTURE` is `observe` by default (a refusal
  logs `would_refuse` and the request is served) and is separate from
  `GATEWAY_IDENTITY_POSTURE`, so the doors and the read path flip independently. Callers obtain
  their own token through `internal_door.service_headers()`, which never raises.

- **The gateway's route ids are published as package data.** (#10)
  `dag_tools/central_gateway/gateway_routes.json` ships in the wheel, so a consumer no longer
  keeps its own copy of the list. Read it through `dag_tools.central_gateway.routes`
  (`load_routes()`, `route_ids()`, `delegatable_route_ids()`) — a loader that imports nothing but
  the standard library, so neither `fastapi` nor `dagster` has to be installed to read it.
  Each route carries **`delegate_rows_may_name`**: read that field rather than deciding the
  answer from the route's id, its module or a list kept elsewhere. A test parses the route
  constants out of the source and fails if the published ids and the code ever disagree.

- **A synthetic earned-value fixture in the demo code location.** (#7)
  An `ev_fixture` asset beside `mesh_demo_customers`, so a governed read of tabular period
  figures has something to read on a demo cluster: same group, same producer IO manager, same
  `DAG_TOOLS_DEMO_MODE` switch. The rows live in a CSV inside the package. **Nothing in code
  names a program**, and with the switch off the module is never imported, so a production
  deployment gains nothing.

### Changed

- **The earned-value fixture carries `bac` and `eac` per work package.** (#11)
  Both are work-package figures at a status date, repeated identically on every one of that work
  package's period rows — exactly as `program_bac` repeats on every row of the program. **A
  reader must take such a figure once per work package and must not sum it over the periods**:
  summed over rows it comes out at one value per period, and the total still conserves, so a
  wrong answer looks right. `bcws`, `bcwp` and `acwp` remain the only per-row amounts and the
  only ones a reader may sum. Both new columns are `Int64`, so no difference taken between them
  can be non-finite.
  The fixture's other columns and types are unchanged. **An existing materialization does not
  gain the columns** — re-materialize `ev_fixture` to pick them up.

- **`OtelApiSyncComponent` schedules from YAML with `cron_tick_passed(...)`, not `on_cron`.**
  Documentation and tests only; no code change. `AutomationCondition.on_cron` can never fire for
  this component — its `all_deps_updated_since_cron` waits on the extraction asset's upstream,
  an external ClickHouse source spec that nothing materializes, so extraction is never requested
  and dispatch waits behind it **silently**. The example README now carries a working
  `post_processing` block and says that the auto-created `default_automation_condition_sensor`
  **starts stopped**. If you hand-wrote a `sensor.py` to work around this, the README block
  replaces it.
  The block requires a Dagster whose component YAML accepts `post_processing`;
  **1.10.19 rejects it and fails the whole component load**, so deployments on that
  version have no YAML schedule and must set the condition from Python. The tests for
  the block skip there rather than fail, naming the missing field.

### Fixed

- **Numbers in a rendered otel→API plan are exact or absent — never `NaN`, `Infinity`, or a
  rounded integer.**
  JSON carries none of those, so a plan could pass review and then fail at dispatch. Two paths
  produced them silently: native template rendering literal-parses string results, so an
  attribute value shaped like an exponent (`"8e01234"`) rendered as a non-finite float — such a
  parse now keeps the original string, and every other literal parse is unchanged, because
  mappings rely on `"0"` arriving as `0`. And the numeric coercion helpers went through
  `float()`: integer text now parses exactly with no rounding past 2\*\*53, non-finite input
  returns the helper's default, and `as_int` refuses a float-parsed value it cannot represent
  exactly. `build_plan` also rejects any non-finite number that still reaches a plan, naming the
  group and field path, so a dry run fails the same way the send would.

- **The user-deployment image's `s3fs` floor is declared on the extra the image installs.** (#9)
  `dag_tools.io_managers.delta` and `.arrow` construct `s3fs.S3FileSystem(endpoint_url=...)` at
  IO-manager construction time. s3fs 0.4.2 predates aiobotocore and passes those kwargs straight
  to botocore, raising `TypeError: Session.__init__() got an unexpected keyword argument
  'endpoint_url'` — so an image that resolved that release could not talk to MinIO at all. The
  `>=2023.1.0` floor existed, but on the `orchestrator` extra, which that image deliberately does
  not install; the image named a bare `s3fs` on its own install line, so the floor never bound.
  The floor now sits on **`broker`**, the extra the image does install, and the Dockerfile's bare
  pin is gone so the declaration is the single source. A Dockerfile-only pin is invisible to
  `uv.lock` and to the test suite, which is why this survived.
