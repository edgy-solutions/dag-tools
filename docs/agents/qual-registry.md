# Inventory, survey and registry

Before touching `dag_tools/inventory/` or `dag_tools/qual/`, read the matching
part of [`docs/RECIPE.md`](../RECIPE.md): the invariants and the ADRs behind them.

### 4c. Survey (`dag_tools.qual.survey`)
- **The load-gate invariant is non-negotiable.** `run_survey` refuses to write anything to the registry when any code location fails to load. The recipe spelled this out: "the registry never contains an inventory for code that doesn't load." This is the contract that makes every downstream qualification phase safe; without it, qualification operators would burn cycles diagnosing inventory drift caused by broken code. The test `test_run_survey_refuses_to_publish_when_load_fails` is the regression — if you change the publisher's control flow and that test fails, the failure is the system warning you off.
- **Capture every warning emitted during load.** Use the `_capture_warnings` context manager (it sets `simplefilter("always")` — equivalent to `python -W all`) around every `importlib` call. Deprecations and experimental-API warnings are part of `load_validation.json`; that's how operators see Dagster drifting across the fleet without manual scraping.
- **Per-item soft-failure**, same discipline as the inventory extractor. One malformed sensor must never abort the whole introspection pass.
- **One pydantic schema per artifact**, each with its own `SCHEMA_VERSION_*` constant. Same additive-only evolution rules as `AssetRecord`. When adding fields, bump the relevant `SCHEMA_VERSION_*` in the same commit; readers tolerate unknown fields.

### 4b. Qualification Registry (`dag_tools.qual.registry`)
- **The layout module owns every S3 key.** `dag_tools/qual/registry/layout.py` is the only place where key strings are constructed. Writers and readers compose paths via helpers like `inventory_artifact_key(repo, sha, filename)` and `latest_pointer_key(repo)`. **Never** literal-string an S3 key anywhere else in the codebase.
- **Immutability is enforced at the storage layer.** Every per-build artifact uses `S3Storage.put_immutable`, which HEAD-then-PUTs and raises `ImmutableKeyExists` on collision. Only `latest.json` (and the equivalent qualification pointers) use `put_mutable`.
- **`latest.json` is written LAST.** `InventoryRegistry.publish_build` writes all immutable artifacts first, then updates the mutable pointer. **Do not reorder** — this invariant is what makes partial publishes invisible to readers. The test `test_pointer_not_updated_when_artifact_write_fails` enforces it; if you change the publish ordering, that test will fail and that failure is the system telling you to stop.
- **Machine-readable JSON is the default CLI output**, per the recipe rule "Every command is idempotent and emits machine-readable JSON". Every `dagtools` sub-command must accept `--format` defaulting to `json`, with `table` available for human consumption.

### 4a. Shared Inventory Contract (`dag_tools.inventory`)
- The `AssetRecord` pydantic schema in `dag_tools/inventory/schema.py` is the **cross-process contract** between the runtime Domain Broker (long-lived pods, last quarter's release) and the CI Dagster qualification survey (every commit, today's release). They will read each other's records across versions.
- **Evolution rules**: additive-only. Never rename or remove fields. Only add new `Optional[...]` fields with defaults, and bump `SCHEMA_VERSION` by 1 in the same commit. Readers tolerate unknown fields via `extra="ignore"`. If you truly need a breaking change, it's a major library version and requires coordinated rollout — talk to the runtime mesh team first.
- **IO manager classification**: extend `dag_tools/inventory/classifier.py::FAMILY_REGISTRY` with the FQN of any new IO manager. MRO walking catches custom subclasses of registered ancestors. The substring fallback is a logged-at-WARNING last resort whose presence in the logs is a signal to add a registry entry.
- **Soft-failure discipline**: the extractor must never abort because one asset is malformed. Wrap every field access in per-field exception handling; record `None` and log WARNING. The whole point of the schema being mostly-optional is to make this safe.
