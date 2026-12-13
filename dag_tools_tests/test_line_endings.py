"""Text files are LF in the repository and on every checkout.

Several tests compare committed files with generated output byte for byte. A
Windows clone made with git's default ``core.autocrlf=true`` used to receive
those files with CRLF and fail the comparisons. The root ``.gitattributes``
now decides line endings for everyone, and this module pins three things:

- the rule is there;
- every tracked file that git reads as binary is covered by an explicit
  rule, so none depends on git's detection to escape conversion;
- no text file is committed with CRLF, which the rule would otherwise
  rewrite on the next commit that touches it.

The questions are put to git itself (``git ls-files --eol``), not answered by
re-implementing its attribute matching.
"""
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
ATTRIBUTES = ROOT / ".gitattributes"


def _eol_rows() -> list[tuple[str, str, str, str]]:
    """(index, worktree, attributes, path) for every tracked file."""
    if shutil.which("git") is None or not (ROOT / ".git").exists():
        pytest.skip("this copy of the source is outside a git checkout")
    out = subprocess.run(
        ["git", "ls-files", "--eol", "-z"],
        cwd=ROOT, capture_output=True, check=True,
    ).stdout.decode("utf-8")
    rows = []
    for record in filter(None, out.split("\0")):
        info, path = record.split("\t", 1)
        index, worktree, attr = info[:7].strip(), info[7:15].strip(), info[15:].strip()
        rows.append((index, worktree, attr, path))
    return rows


def _uncovered_binaries(rows: list[tuple[str, str, str, str]]) -> list[str]:
    return [path for index, _, attr, path in rows if index == "i/-text" and attr != "attr/-text"]


def _crlf_text(rows: list[tuple[str, str, str, str]]) -> list[str]:
    return [
        path for index, _, attr, path in rows
        if index in ("i/crlf", "i/mixed") and attr != "attr/-text"
    ]


def test_the_root_rule_gives_text_files_lf() -> None:
    rules = [
        line.split() for line in ATTRIBUTES.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]
    assert ["*", "text=auto", "eol=lf"] in rules


def test_the_attributes_file_itself_is_lf() -> None:
    assert b"\r" not in ATTRIBUTES.read_bytes()


def test_git_parsed_the_rows() -> None:
    rows = _eol_rows()
    assert len(rows) > 500
    assert all(index.startswith("i/") and attr.startswith("attr/") for index, _, attr, _ in rows)


def test_every_binary_file_has_an_explicit_rule() -> None:
    assert _uncovered_binaries(_eol_rows()) == []


def test_no_text_file_is_committed_with_crlf() -> None:
    assert _crlf_text(_eol_rows()) == []


def test_a_python_file_is_text_with_lf() -> None:
    by_path = {path: (index, attr) for index, _, attr, path in _eol_rows()}
    index, attr = by_path["dag_tools_tests/test_line_endings.py"]
    assert attr == "attr/text=auto eol=lf"
    assert index == "i/lf"


def test_control_a_binary_without_a_rule_is_seen() -> None:
    rows = [("i/-text", "w/-text", "attr/text=auto eol=lf", "docs/diagram.pdf")]
    assert _uncovered_binaries(rows) == ["docs/diagram.pdf"]


def test_control_a_crlf_text_file_is_seen() -> None:
    rows = [
        ("i/crlf", "w/crlf", "attr/text=auto eol=lf", "docs/notes.md"),
        ("i/crlf", "w/crlf", "attr/-text", "examples/bundle/readme.txt"),
    ]
    assert _crlf_text(rows) == ["docs/notes.md"]
