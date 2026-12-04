# Schedules across components

### 4x. ScheduleComponent (`dag_tools.components.schedule`)
*One YAML file of schedules, each an asset job over keys from any component.*

- **A custom `AssetSelection` subclass, because only it sees the whole graph.** The component is built before the other components' assets exist in one place; an asset job's selection is resolved when the code location loads (`validate_loadable`, `get_repository_def`), with the full asset graph. `ScheduleSelection.resolve_inner` does every refusal there, so each is a load failure naming the schedule. Checked on Dagster 1.13.1: `validate_loadable` and `get_all_jobs()` both pass with the subclass. Identity equality/hash on purpose.
- **Present means in the graph AND executable.** An external `AssetSpec` is in the graph but a job cannot run it; counting it present would load a job that selects nothing for that key. A selection string keeps executable keys only.
- **Exclusion uses the other schedule's OWN selection**, resolved leniently, before that schedule's own exclusions: A's missing keys never fail B, and the result does not depend on the order of the file. Self, unknown name and mutual exclusion are refused at build.
- **No skip-while-running guard, on purpose.** Hand-written schedules had none; the dlt component's own `schedule:` has one (§4p). Same results as before the move.
- **The schedule name is Dagster's default `<name>_schedule`**, equal to a hand-written one. Cross-file repeats of a job or schedule name are refused by `project_defs` (§4w).
- Keys are `/`-split into `AssetKey`, never parsed as a selection, so `a-b/c d` is one key. Models carry `extra="forbid"` (§4p).
- Regressions (`test_schedule_component.py`): `test_control_a_correct_file_selects_exactly_the_expected_keys`, `test_a_non_executable_spec_counts_as_missing`, `test_a_hostile_key_segment_is_a_key_not_a_selection`, `test_my_missing_keys_do_not_fail_the_other`, `test_empty_after_exclusion_is_refused_naming_the_schedule`, `test_env_override_wins_over_the_declared_size`.
