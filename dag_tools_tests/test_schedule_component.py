"""``ScheduleComponent``: names, sizes, selections resolved at load, exclusions, refusals."""
import json
from typing import Any, Dict, List, Optional

import dagster as dg
import pytest
from dagster import DefaultScheduleStatus

from dag_tools.components.schedule import ScheduleComponent
from dag_tools.utils.k8s import resolve_k8s_resource_tags

SIZES = {"SMALL": {"cpu": "500m", "memory": "1Gi"}, "LARGE": {"cpu": "2", "memory": "6Gi"}}


@dg.asset(key=["src", "orders", "lines"])
def lines() -> None: ...


@dg.asset(key=["src", "orders", "headers"], group_name="orders")
def headers() -> None: ...


@dg.multi_asset(name="hostile_op", outs={"out": dg.AssetOut(key=["a-b", "c d"], group_name="orders")})
def hostile() -> None: ...


EXTERNAL = dg.AssetSpec(key=["src", "orders", "external"])


def _sched(name: str, select: Any, **kw: Any) -> Dict[str, Any]:
    return {"name": name, "cron": "*/5 * * * *", "select": select, **kw}


def _keys(*paths: str) -> Dict[str, List[str]]:
    return {"keys": list(paths)}


def _component(schedules: List[Dict[str, Any]], sizes: Optional[Dict[str, Any]] = SIZES,
               timezone: str = "UTC") -> ScheduleComponent:
    return ScheduleComponent(timezone=timezone, schedules=schedules, sizes=sizes)


def _load(schedules: List[Dict[str, Any]], **kw: Any) -> dg.Definitions:
    """Merge the component's defs with the assets and force what a code location forces."""
    defs = dg.Definitions.merge(
        dg.Definitions(assets=[lines, headers, hostile, EXTERNAL]),
        _component(schedules, **kw).build_defs(None),
    )
    defs.validate_loadable(defs)
    repo = defs.get_repository_def()
    repo.get_all_jobs()  # resolves every selection and builds the snapshots
    return defs


def _job_keys(defs: dg.Definitions, name: str) -> set:
    return {k.to_user_string() for k in defs.resolve_job_def(name).asset_layer.executable_asset_keys}


def _refused(schedules: List[Dict[str, Any]], **kw: Any) -> str:
    with pytest.raises(Exception) as caught:
        _load(schedules, **kw)
    # Dagster wraps a selection's refusal as "Failed to resolve asset job X"; ours is the cause
    texts, error = [], caught.value
    while error is not None:
        texts.append(str(error))
        error = error.__cause__ or error.__context__
    return " | ".join(texts)


# names, cron, status -------------------------------------------------------------------

def test_job_schedule_cron_timezone_and_stopped_by_default() -> None:
    defs = _load([_sched("fast_refresh", _keys("src/orders/lines"))], timezone="Europe/Paris")
    job = defs.resolve_job_def("fast_refresh")
    assert job.name == "fast_refresh"
    schedule = defs.resolve_schedule_def("fast_refresh_schedule")
    assert schedule.cron_schedule == "*/5 * * * *"
    assert schedule.execution_timezone == "Europe/Paris"
    assert schedule.default_status == DefaultScheduleStatus.STOPPED


def test_enabled_schedule_is_running() -> None:
    defs = _load([_sched("fast_refresh", _keys("src/orders/lines"), enabled=True)])
    assert defs.resolve_schedule_def("fast_refresh_schedule").default_status == DefaultScheduleStatus.RUNNING


def test_control_a_correct_file_selects_exactly_the_expected_keys() -> None:
    defs = _load([
        _sched("fast_refresh", _keys("src/orders/lines", "src/orders/headers")),
        _sched("daily_refresh", "group:orders"),
    ])
    assert _job_keys(defs, "fast_refresh") == {"src/orders/lines", "src/orders/headers"}
    assert _job_keys(defs, "daily_refresh") == {"src/orders/headers", "a-b/c d"}


def test_a_hostile_key_segment_is_a_key_not_a_selection() -> None:
    defs = _load([_sched("only_odd", _keys("a-b/c d"))])
    assert _job_keys(defs, "only_odd") == {"a-b/c d"}


# sizes ---------------------------------------------------------------------------------

def test_size_tags_equal_the_helper_output_and_merge_with_tags() -> None:
    defs = _load([_sched("fast_refresh", _keys("src/orders/lines"), size="LARGE", tags={"team": "data"})])
    tags = defs.resolve_job_def("fast_refresh").tags
    expected = resolve_k8s_resource_tags("LARGE", default_cpu="2", default_mem="6Gi")
    assert tags["team"] == "data"
    # Dagster stores job tag values as JSON strings
    assert json.loads(tags["dagster-k8s/config"]) == expected["dagster-k8s/config"]


def test_env_override_wins_over_the_declared_size(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LARGE_CPU_REQUEST", "4")
    defs = _load([_sched("fast_refresh", _keys("src/orders/lines"), size="LARGE")])
    resources = json.loads(defs.resolve_job_def("fast_refresh").tags["dagster-k8s/config"])["container_config"]["resources"]
    assert resources["requests"]["cpu"] == "4"
    assert resources["requests"]["memory"] == "6Gi"


def test_no_size_means_no_k8s_tag() -> None:
    defs = _load([_sched("fast_refresh", _keys("src/orders/lines"))])
    assert "dagster-k8s/config" not in defs.resolve_job_def("fast_refresh").tags


def test_unknown_size_is_refused_naming_schedule_and_size() -> None:
    text = _refused([_sched("fast_refresh", _keys("src/orders/lines"), size="HUGE")])
    assert "fast_refresh" in text and "HUGE" in text


def test_k8s_tag_beside_size_is_refused() -> None:
    text = _refused([_sched("fast_refresh", _keys("src/orders/lines"), size="SMALL",
                            tags={"dagster-k8s/config": {}})])
    assert "fast_refresh" in text and "dagster-k8s/config" in text


# missing keys --------------------------------------------------------------------------

def test_a_missing_key_fails_by_default_naming_schedule_and_key() -> None:
    text = _refused([_sched("fast_refresh", _keys("src/orders/lines", "src/orders/gone"))])
    assert "fast_refresh" in text and "src/orders/gone" in text


def test_skip_drops_a_missing_key() -> None:
    defs = _load([_sched("fast_refresh", _keys("src/orders/lines", "src/orders/gone"), missing="skip")])
    assert _job_keys(defs, "fast_refresh") == {"src/orders/lines"}


def test_a_non_executable_spec_counts_as_missing() -> None:
    text = _refused([_sched("fast_refresh", _keys("src/orders/lines", "src/orders/external"))])
    assert "src/orders/external" in text
    defs = _load([_sched("fast_refresh", _keys("src/orders/lines", "src/orders/external"), missing="skip")])
    assert _job_keys(defs, "fast_refresh") == {"src/orders/lines"}


def test_many_missing_keys_are_capped() -> None:
    gone = [f"src/x/k{i}" for i in range(14)]
    text = _refused([_sched("fast_refresh", _keys("src/orders/lines", *gone))])
    assert "and 4 more" in text


# selection strings ---------------------------------------------------------------------

def test_a_selection_string_skips_non_executable_keys() -> None:
    defs = _load([_sched("by_prefix", 'key:"src/orders/*"')])
    assert _job_keys(defs, "by_prefix") == {"src/orders/lines", "src/orders/headers"}


def test_a_bad_selection_string_is_refused_naming_the_schedule() -> None:
    text = _refused([_sched("daily_refresh", "group:(")])
    assert "daily_refresh" in text


# exclusions ----------------------------------------------------------------------------

def test_exclude_from_removes_my_keys_from_the_other() -> None:
    defs = _load([
        _sched("fast_refresh", _keys("src/orders/headers"), exclude_from=["daily_refresh"]),
        _sched("daily_refresh", "group:orders"),
    ])
    assert _job_keys(defs, "daily_refresh") == {"a-b/c d"}
    assert _job_keys(defs, "fast_refresh") == {"src/orders/headers"}


def test_my_missing_keys_do_not_fail_the_other() -> None:
    defs = _load([
        _sched("fast_refresh", _keys("src/orders/headers", "src/orders/gone"), missing="skip",
               exclude_from=["daily_refresh"]),
        _sched("daily_refresh", "group:orders"),
    ])
    assert _job_keys(defs, "daily_refresh") == {"a-b/c d"}


def test_unknown_self_and_mutual_exclusion_are_refused() -> None:
    a = _keys("src/orders/lines")
    b = _keys("src/orders/headers")
    assert "nowhere" in _refused([_sched("one", a, exclude_from=["nowhere"])])
    assert "one" in _refused([_sched("one", a, exclude_from=["one"])])
    text = _refused([_sched("one", a, exclude_from=["two"]), _sched("two", b, exclude_from=["one"])])
    assert "one" in text and "two" in text and "each other" in text


def test_empty_after_exclusion_is_refused_naming_the_schedule() -> None:
    text = _refused([
        _sched("fast_refresh", _keys("src/orders/lines"), exclude_from=["daily_refresh"]),
        _sched("daily_refresh", _keys("src/orders/lines")),
    ])
    assert "daily_refresh" in text and "selects no assets" in text


def test_empty_after_skip_is_refused_naming_the_schedule() -> None:
    text = _refused([_sched("fast_refresh", _keys("src/orders/gone"), missing="skip")])
    assert "fast_refresh" in text and "selects no assets" in text


# the file itself -----------------------------------------------------------------------

def test_duplicate_names_in_a_file_are_refused() -> None:
    text = _refused([_sched("fast_refresh", _keys("src/orders/lines")),
                     _sched("fast_refresh", _keys("src/orders/headers"))])
    assert "fast_refresh" in text and "twice" in text


def test_no_schedules_is_refused() -> None:
    assert "no `schedules`" in _refused([])


def test_an_invalid_cron_is_refused_naming_the_schedule() -> None:
    text = _refused([{"name": "fast_refresh", "cron": "nope", "select": _keys("src/orders/lines")}])
    assert "fast_refresh" in text and "cron" in text


def test_an_unknown_yaml_key_is_refused() -> None:
    assert "crn" in _refused([{**_sched("fast_refresh", _keys("src/orders/lines")), "crn": "x"}])
    assert "slect" in _refused([{"name": "x", "cron": "* * * * *", "select": {"keys": ["a"], "slect": 1}}])
