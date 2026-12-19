"""``dlt_heal.decide``: which resources to heal and why. No database, no Dagster."""
import pytest
from pydantic import ValidationError

from dag_tools.asset_wrappers.dlt_heal import (
    EMPTY,
    MISSING,
    HealSettings,
    ResourceTables,
    decide,
    tables_to_probe_for_emptiness,
)

TABLES = {
    "alpha": ResourceTables(root=("alpha",), nested=("alpha__items",)),
    "beta": ResourceTables(root=("beta",)),
}
EVERYTHING = {"alpha", "alpha__items", "beta"}
BOTH = HealSettings(missing_tables=True, empty_tables=True)


def test_the_block_defaults_to_both_switches_off():
    settings = HealSettings()
    assert (settings.missing_tables, settings.empty_tables, settings.enabled) == (False, False, False)


def test_an_unknown_key_in_the_block_is_refused():
    with pytest.raises(ValidationError):
        HealSettings(missing_table=True)


def test_nothing_missing_and_nothing_empty_heals_nothing():
    assert not decide(TABLES, EVERYTHING, set(), {"alpha", "beta"}, BOTH)


def test_a_missing_root_table_heals_its_resource_only():
    plan = decide(TABLES, EVERYTHING - {"beta"}, set(), set(), BOTH)
    assert plan.resources == {"beta": MISSING}
    assert plan.tables == {"beta": MISSING}


def test_a_missing_nested_table_heals_its_resource():
    plan = decide(TABLES, EVERYTHING - {"alpha__items"}, set(), set(), BOTH)
    assert plan.resources == {"alpha": MISSING}
    assert plan.tables == {"alpha__items": MISSING}


def test_a_missing_table_is_ignored_when_missing_tables_is_off():
    settings = HealSettings(empty_tables=True)
    assert not decide(TABLES, EVERYTHING - {"beta"}, set(), {"beta"}, settings)


def test_an_empty_table_with_a_cursor_heals_when_empty_tables_is_on():
    plan = decide(TABLES, EVERYTHING, {"beta"}, {"beta"}, BOTH)
    assert plan.resources == {"beta": EMPTY}
    assert plan.tables == {"beta": EMPTY}


def test_an_empty_table_is_ignored_when_empty_tables_is_off():
    settings = HealSettings(missing_tables=True)
    assert not decide(TABLES, EVERYTHING, {"beta"}, {"beta"}, settings)


def test_an_empty_table_without_a_stored_cursor_is_left_alone():
    assert not decide(TABLES, EVERYTHING, {"beta"}, set(), BOTH)


def test_an_empty_nested_table_is_never_a_reason():
    assert not decide(TABLES, EVERYTHING, {"alpha__items"}, {"alpha"}, BOTH)


def test_a_resource_both_missing_and_empty_is_reported_missing():
    plan = decide(TABLES, EVERYTHING - {"alpha__items"}, {"alpha"}, {"alpha"}, BOTH)
    assert plan.resources == {"alpha": MISSING}


def test_a_missing_table_is_not_also_counted_empty():
    plan = decide(TABLES, EVERYTHING - {"beta"}, {"beta"}, {"beta"}, HealSettings(empty_tables=True))
    assert not plan


def test_only_cursor_resources_root_tables_are_probed_for_emptiness():
    assert tables_to_probe_for_emptiness(TABLES, {"alpha"}, BOTH) == ("alpha",)
    assert tables_to_probe_for_emptiness(TABLES, {"alpha", "beta"}, HealSettings(missing_tables=True)) == ()
