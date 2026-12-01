# Airbyte

### 4t. Airbyte (`dag_tools.components.airbyte`, `AirbyteComponent`)
*One component instance exposes an Airbyte server's destination tables as assets and registers one SQL IO manager per connection. `schema.py` validates, `client.py` talks to `/api/v1`, `catalog.py` holds the key and table rules (no I/O), `component.py` is the Dagster surface. Regressions are in `dag_tools_tests/test_airbyte_component.py`, which replaces only `requests.request`.*
- **No `dagster-airbyte` dependency.** The client is a few `requests` calls. `AirbyteProject.assets` is always a plain list.
- **The API is asked once, when the code location loads.** The snapshot is stored as reconstruction metadata and run workers read it back, so a run does not need Airbyte to be up. It is an allow-list: a destination's configuration is never copied whole, because that metadata is persisted. Only `io_manager_fields` widens it. Regressions: `test_a_run_worker_reuses_the_recorded_state_without_the_api`, `test_no_secret_enters_the_recorded_snapshot`.
- **A password is a late-bound `EnvVar`, and a missing one is never replaced.** A username in its place would reach the database as a wrong login instead of a clear error. With no variable set, definitions still load; the run fails naming the variable. Regressions: `test_a_missing_password_is_never_the_username`, `test_a_password_is_bound_when_the_run_starts_not_when_definitions_load`.
- **A path cannot say what its parts are, so the resolver looks it up.** Database, schema and prefix are each optional in a key. `resolve_source` reads the map the catalog registered and parses only an unknown path. Airbyte concatenates the prefix verbatim: prefix `a_` and stream `b` is table `a_b`, while the key keeps them as two segments.
- **The resolver is registered before any IO manager is built.** `SQLIOManager` falls back to its default resolver for an unknown name without a word. `source_resolver_names` registers it under more names.
- **`inclusions` / `exclusions` filter assets in both modes and never filter resources.** Something may read through a connection whose assets another location owns. Regression: `test_selection_filters_assets_in_both_modes_and_never_resources`.
- **Two connection names can fold to one resource key.** The first by `(name, id)` keeps it and later ones get `_<connection id>`. The sort is what keeps a key from moving between loads.
- **An asset names an `io_manager_key` only when that resource exists.** A dangling key fails the whole location.
- **Starting a sync is not retried; everything else is.** A lost response would start a second one. A job we stop waiting for is cancelled. Regressions: `test_starting_a_sync_is_never_retried`, `test_a_timeout_cancels_the_job`.
- **An unset `{env: X}` takes the field's default.** Reading it as false would silently turn `assets_as_sources` off.
- **Attributes and spec fields are one set, with the same defaults.** Two tests hold them equal; add a field to both.
- **`build_defs` accepts `None`.** A hand-written `Definitions` calls it, or `build_airbyte_project`, without a load context.
