"""The one Dagster name `project_defs` imports that Dagster does not export.

`_asset_names` (the cross-file asset key check) imports `PythonFileDecl` from
`dagster.components.core.decl` and returns quietly when that import fails, so that the code
location still loads under Dagster's own duplicate-key refusal, which names only the key. That
fallback is accepted. These tests keep it from happening unnoticed: on a Dagster that has the entry
point, the import must work, and `_asset_names` must still import it from the place tested here.
"""
from __future__ import annotations

import inspect

import dagster as dg
import pytest

from dag_tools import project_defs

MODULE = "dagster.components.core.decl"
NAME = "PythonFileDecl"

needs_1_11 = pytest.mark.skipif(
    not (hasattr(dg, "load_from_defs_folder") and hasattr(dg, "ComponentTree")),
    reason="needs Dagster 1.11 or newer",
)


@needs_1_11
def test_the_class_the_cross_file_asset_check_needs_still_imports() -> None:
    try:
        module = __import__(MODULE, fromlist=[NAME])
        found = getattr(module, NAME)
    except (ImportError, AttributeError) as error:
        pytest.fail(
            f"Dagster {dg.__version__} no longer has {MODULE}.{NAME}. project_defs._asset_names "
            f"now skips the cross-file asset key check without a word; only Dagster's own refusal, "
            f"which names the key and not the files, is left. Find where {NAME} moved and update "
            f"project_defs and this test. ({error})"
        )
    assert isinstance(found, type)


def test_the_check_imports_it_from_the_place_tested_here() -> None:
    assert f"from {MODULE} import {NAME}" in inspect.getsource(project_defs._asset_names)
