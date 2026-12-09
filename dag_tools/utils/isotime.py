"""ISO-8601 timestamp parsing that reads the same on every supported Python.

``datetime.fromisoformat`` accepts a trailing ``Z`` from Python 3.11 on and
refuses it on 3.10, which this library still supports. A timestamp the
library accepts on one supported Python must be accepted on all of them, so
every library call site that parses an ISO timestamp goes through here.
"""

from __future__ import annotations

from datetime import datetime

__all__ = ["parse_iso_datetime"]


def parse_iso_datetime(text: str) -> datetime:
    """``datetime.fromisoformat``, with a trailing ``Z`` read as UTC on 3.10 too.

    Only an upper-case ``Z`` is translated, because that is the one spelling
    3.11's ``fromisoformat`` adds. Anything else is passed through unchanged
    and raises ``ValueError`` exactly as ``fromisoformat`` does.
    """
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text)
