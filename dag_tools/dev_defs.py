"""Read a component's defs.yaml outside a Dagster code location.

``dagtools dlt`` and ``dagtools dbt`` run one component from its YAML. A component may
name another one (a connection, an IO manager resource, an upstream stage), which Dagster
reads through ``context.load_component`` while it loads the code location. :class:`DevContext`
is the small stand-in that gives the real resolution functions the same method, so a local
run resolves a reference with the code the deployed location runs, on any Dagster version.

Nothing here imports Dagster, dlt or dbt at module level: ``[qual]`` installs none of them.

The env-template rendering is deliberately small. ``{{ env.NAME }}``, ``{{ env('NAME') }}``,
``{{ env("NAME") }}`` and ``{{ env['NAME'] }}`` are rendered, as Dagster's ``EnvScope`` does.
Any other ``{{`` would render differently than Dagster does, which is worse than refusing.
"""
from __future__ import annotations

import importlib
import os
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

_NAME = r"[A-Za-z_][A-Za-z0-9_]*"

#: One of the four supported spellings; the name is in whichever group matched.
ENV_TEMPLATE = re.compile(
    r"\{\{\s*env\s*(?:"
    rf"\.(?P<dot>{_NAME})"
    rf"|\(\s*(?P<q1>['\"])(?P<paren>{_NAME})(?P=q1)\s*\)"
    rf"|\[\s*(?P<q2>['\"])(?P<bracket>{_NAME})(?P=q2)\s*\]"
    r")\s*\}\}"
)

#: A ``{{`` that does not start one of the supported spellings.
UNSUPPORTED_TEMPLATE = re.compile(
    r"\{\{(?!\s*env\s*(?:"
    rf"\.{_NAME}"
    rf"|\(\s*(['\"]){_NAME}\1\s*\)"
    rf"|\[\s*(['\"]){_NAME}\2\s*\]"
    r")\s*\}\})"
)


class DefsError(Exception):
    """The defs file cannot be turned into something runnable."""


def _template_name(match: "re.Match[str]") -> str:
    return match.group("dot") or match.group("paren") or match.group("bracket")


def template_env_vars(text: str) -> List[str]:
    """The names ``{{ env... }}`` templates in ``text`` read, once each, in order."""
    return list(dict.fromkeys(_template_name(m) for m in ENV_TEMPLATE.finditer(text)))


def env_ref_names(doc: Any) -> List[str]:
    """The names ``{env: NAME}`` mappings in ``doc`` read, once each, in order."""
    found: List[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            name = node.get("env")
            if isinstance(name, str) and name not in found:
                found.append(name)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(doc)
    return found


def referenced_env_vars(raw: str, doc: Any = None) -> List[str]:
    """Every environment variable this defs file needs, in every form.

    Config declares credentials two ways -- ``{{ env... }}`` in the YAML text and
    ``{env: NAME}`` as a mapping a consumer resolves -- so "what do I need to set" is
    derivable rather than something to hand-maintain in a .env.example that drifts.
    """
    found = template_env_vars(raw)
    for name in env_ref_names(doc if doc is not None else yaml.safe_load(raw)):
        if name not in found:
            found.append(name)
    return found


def render(text: str, path: Any) -> str:
    """``text`` with its env templates replaced by the variables' values.

    An unset variable renders as the empty string, so a caller can report every missing
    name at once instead of one per run.
    """
    unsupported = UNSUPPORTED_TEMPLATE.search(text)
    if unsupported:
        line = text[: unsupported.start()].count("\n") + 1
        raise DefsError(
            f"{path}:{line} uses templating beyond env('NAME'). Only "
            f"'{{{{ env.NAME }}}}', \"{{{{ env('NAME') }}}}\" and \"{{{{ env['NAME'] }}}}\" are "
            f"resolved here; anything else would render differently than Dagster does, and a "
            f"config that means one thing locally and another when deployed is worse than a "
            f"refusal."
        )
    return ENV_TEMPLATE.sub(lambda m: os.environ.get(_template_name(m), ""), text)


def load_defs(path: Any) -> Tuple[Dict[str, Any], List[str]]:
    """Parse a defs.yaml with env templates resolved.

    Returns ``(document, referenced_env_var_names)``. Unset variables substitute as empty
    rather than raising here, so ``dagtools dlt env`` can report the whole list at once.
    """
    text = Path(path).read_text(encoding="utf-8")
    resolved = render(text, path)
    names = referenced_env_vars(text)
    doc = yaml.safe_load(resolved) or {}
    return doc, names


def defs_root(path: Any, explicit: Optional[Any] = None) -> Path:
    """The folder component paths are relative to: ``explicit``, else the nearest ``defs``.

    The nearest folder named ``defs`` that holds the defs.yaml, directly or further up.
    """
    if explicit:
        return Path(explicit)
    here = Path(path).resolve().parent
    for folder in (here, *here.parents):
        if folder.name == "defs":
            return folder
    raise DefsError(
        f"{path}: no folder named 'defs' above this file, so the components it names cannot "
        f"be found. Pass the folder component paths are relative to with --defs-root."
    )


def import_type(where: str, dotted: Any) -> Any:
    if not isinstance(dotted, str) or "." not in dotted:
        raise DefsError(f"{where}: `type` must be a dotted path to a component class, got {dotted!r}")
    module_name, _, attr = dotted.rpartition(".")
    try:
        module = importlib.import_module(module_name)
        return getattr(module, attr)
    except (ImportError, AttributeError) as error:
        raise DefsError(f"{where}: cannot import the component type {dotted!r}: {error}") from error


class DevContext:
    """What the resolution functions read from a load context: ``load_component``, ``build_defs``.

    ``load_component(path)`` reads ``<root>/<path>/defs.yaml``, renders its env templates,
    and builds the class its ``type`` names, as Dagster's own loader does. Each path is
    read once. ``build_defs(path)`` builds that component's definitions, once, with a context
    of its own whose ``path`` is its folder. ``template_env`` lists the variables the
    templates of every file read so far named, for ``dagtools ... env``.
    """

    def __init__(self, root: Any, path: Optional[Any] = None, _share: Optional["DevContext"] = None) -> None:
        self.root = Path(root)
        self.path = Path(path) if path is not None else self.root
        self.template_env: List[str] = _share.template_env if _share else []
        self._loaded: Dict[str, Any] = _share._loaded if _share else {}
        self._built: Dict[str, Any] = _share._built if _share else {}

    def load_component(self, path: Any) -> Any:
        key = str(path)
        if key not in self._loaded:
            self._loaded[key] = self._read(key)
        return self._loaded[key]

    def build_defs(self, path: Any) -> Any:
        key = str(path)
        if key not in self._built:
            component = self.load_component(key)
            child = DevContext(self.root, self.root / key, _share=self)
            self._built[key] = component.build_defs(child)
        return self._built[key]

    def _read(self, path: str) -> Any:
        folder = self.root / path
        file = folder / "defs.yaml"
        if not folder.is_dir():
            raise DefsError(f"component {path!r}: there is no folder {folder}")
        if not file.is_file():
            raise DefsError(f"component {path!r}: there is no defs.yaml in {folder}")
        text = file.read_text(encoding="utf-8")
        doc = yaml.safe_load(render(text, file)) or {}
        for name in template_env_vars(text):
            if name not in self.template_env:
                self.template_env.append(name)
        if not isinstance(doc, dict):
            raise DefsError(f"component {path!r}: {file} is not a mapping")
        cls = import_type(f"component {path!r} ({file})", doc.get("type"))
        try:
            return cls.resolve_from_dict(doc.get("attributes") or {})
        except Exception as error:
            raise DefsError(f"component {path!r} ({file}): {error}") from error


def load_env_file(path: Optional[Any] = None) -> Optional[Path]:
    """Put a .env file's variables in the environment, never overriding one already set.

    With no ``path``, ``.env`` in the current directory is read if it exists. An explicit
    ``path`` that does not exist is refused. Returns the file read, or ``None``.
    """
    if path is None:
        file = Path(".env")
        if not file.is_file():
            return None
    else:
        file = Path(path)
        if not file.is_file():
            raise DefsError(f"--env-file {file}: no such file")
    try:
        from dotenv import load_dotenv
    except ImportError as error:  # pragma: no cover - a dagster dependency
        raise DefsError(f"reading {file} needs python-dotenv: {error}") from error
    load_dotenv(file, override=False)
    return file
