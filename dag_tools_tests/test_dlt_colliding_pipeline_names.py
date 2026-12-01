"""Colliding pipeline names are refused by the YAML keys that caused them.

Dagster refuses them too, but it names only the generated definition, and at
``get_repository_def()`` a colliding op does not raise at all (measured: only
``get_all_jobs()`` does). So the refusal is asserted at component load.
"""
import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")

from dagster._core.errors import DagsterInvalidDefinitionError  # noqa: E402

from dag_tools.components.dlt_pipeline import component as module  # noqa: E402
from dag_tools_tests._dlt_component_helpers import load_component  # noqa: E402

TABLES = ("widgets", "gadgets")
SCHEDULE = {"cron": "0 1 * * *"}


def _load(tmp_path, monkeypatch, pipelines):
    return load_component(tmp_path, monkeypatch, pipelines=pipelines, tables=TABLES)


@pytest.mark.parametrize("extra", [{}, {"schedule": SCHEDULE}], ids=["plain", "scheduled"])
def test_the_refusal_names_both_keys_and_the_shared_name(tmp_path, monkeypatch, extra):
    with pytest.raises(Exception) as caught:
        _load(tmp_path, monkeypatch, {
            "fast": {"name": "shared", "sources": ["widgets"], **extra},
            "slow": {"name": "shared", "sources": ["gadgets"], **extra},
        })
    text = _chain(caught.value)
    assert "pipelines 'fast' and 'slow' both build the op" in text
    assert "both are named 'shared'" in text


def test_a_name_equal_to_another_pipelines_key_is_refused(tmp_path, monkeypatch):
    with pytest.raises(Exception) as caught:
        _load(tmp_path, monkeypatch, {
            "fast": {"sources": ["widgets"]},
            "slow": {"name": "fast", "sources": ["gadgets"]},
        })
    assert "pipelines 'fast' and 'slow'" in _chain(caught.value)


def test_distinct_names_load(tmp_path, monkeypatch):
    defs = _load(tmp_path, monkeypatch, {
        "fast": {"sources": ["widgets"], "schedule": SCHEDULE},
        "slow": {"sources": ["gadgets"], "schedule": SCHEDULE},
    })
    assert len(list(defs.get_repository_def().get_all_jobs())) >= 3


def test_control_without_the_check_the_load_fails_and_names_neither_key(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "_claim_names", lambda *a, **k: None)
    with pytest.raises(DagsterInvalidDefinitionError) as caught:
        _load(tmp_path, monkeypatch, {
            "fast": {"name": "shared", "sources": ["widgets"]},
            "slow": {"name": "shared", "sources": ["gadgets"]},
        }).get_repository_def().get_all_jobs()
    assert "fast" not in str(caught.value) and "slow" not in str(caught.value)


def test_different_names_with_one_generated_name_are_both_reported():
    claimed = {}
    module._claim_names(claimed, "a", "x", [("schedule", "x_schedule")])
    with pytest.raises(ValueError, match="they are named 'x' and 'y'"):
        module._claim_names(claimed, "b", "y", [("schedule", "x_schedule")])


def test_one_pipeline_may_repeat_its_own_name_and_kinds_do_not_mix():
    claimed = {}
    module._claim_names(claimed, "a", "x", [("job", "n"), ("job", "n")])
    module._claim_names(claimed, "b", "y", [("schedule", "n")])


def _chain(exc):
    parts = []
    while exc is not None:
        parts.append(str(exc))
        exc = exc.__cause__ or exc.__context__
    return "\n".join(parts)
