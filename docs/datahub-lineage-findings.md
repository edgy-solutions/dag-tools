# DataHub lineage: four findings

This page lists four problems with the lineage dag-tools publishes to DataHub today, in plain words, so
the results can be compared with another deployment. Each one is a test in
`dag_tools_tests/test_datahub_lineage_findings.py`, marked as an expected failure. The tests read the
characterization recordings (`dag_tools_tests/datahub_characterization/recorded/`): what dag-tools
published to a real DataHub, read back, on the oldest and the newest server the characterization runs
against. The two servers show the same thing for all four findings.

Nothing here changes what dag-tools publishes. Each fix needs its own ruling. When a fix lands and the
recordings are redone, the matching test passes, and pytest then reports it as an unexpected pass until
its mark is removed.

## 1. An asset is published twice: on the platform that stores it and on the dagster platform

**Published today.** Each dbt model is in the catalog twice. The lineage sensor publishes it on the
dagster platform (`dbt.char_marts.berth_load`, with a description), and dbt's own ingest publishes it as
the ClickHouse table (`char_marts.berth_load`). A mixed-case dlt table (`DockShifts`, or `GateLogs` with
SQL Server) also shows up as an empty dagster entry, `dlt.char_wh.landing___dock_shifts`, next to its
ClickHouse table. This happens in the postgres, mssql, s3 and superset jobs.

**What a reader expects.** One dataset for each asset, on the platform that stores it.

**Scope.** The doubles are the dbt models and the mixed-case dlt table. A dlt table with a lower-case
name, and each source table, has no dagster entry. (dbt's ingest also adds a dbt-platform entry for each
table it reads, which DataHub shows as a sibling of the table.) The lineage component's `emit_dagster_assets` setting,
which is off by default and off in the recordings, would put every asset on both platforms.

Test: `test_each_asset_is_one_dataset_not_a_dagster_twin_beside_a_physical_one`.

## 2. The sensor gives dbt models no physical URN

**Published today.** The lineage sensor names every dbt model and seed only on the dagster platform
(`dbt.<schema>.<model>`). It never names the ClickHouse table that dbt built. The dbt job, which runs dbt
with no ingest of its own, shows that this is all the sensor publishes for dbt.

**What a reader expects.** The sensor names the table dbt built, `clickhouse <schema>.<model>`, which is
the same name dbt's own ingest uses.

Test: `test_the_sensor_gives_each_dbt_model_its_physical_urn`.

## 3. Edges between two writers dead-end because the names are spelled differently

**Published today.** dlt writes the source table `DockShifts` to ClickHouse as `landing___dock_shifts`,
with an underscore between the words. The sensor names that ClickHouse table `landing___dockshifts`,
with none. The dbt model that reads the table (`crew_berths`) gets its upstream edge from the `dock_shifts`
spelling, so the edge ends at an empty entry. The table that is described, and whose lineage leads back
to the source, uses the other spelling. The lineage from the source to the model is cut in two. The SQL
Server job does the same with `GateLogs` (`yard___gate_logs` and `yard___gatelogs`).

**What a reader expects.** No edge ends at an empty entry whose name differs from a described dataset's
name only by an underscore. The source, the landed table and the model are one connected path.

Test: `test_a_cross_writer_edge_does_not_dead_end_on_spelling`.

## 4. The SQL IO manager publishes ClickHouse assets on the dagster platform only

**Published today.** In the clickhouse job, two assets are written to ClickHouse through
`ConfigurableSQLIOManager`, and the sensor names both only on the dagster platform
(`char_wh.yard_tallies`, `char_wh.berth.Moorings`). The IO manager reports no platform for a
`clickhousedb` target, so nothing links these assets to the tables DataHub's own ClickHouse ingest finds.

**What a reader expects.** The table the IO manager wrote, named the way DataHub's ClickHouse ingest
names it (`clickhouse char_wh.yard_tallies`), and no dataset for it on the dagster platform only.

Test: `test_the_sql_io_manager_publishes_a_clickhouse_asset_on_clickhouse`.
