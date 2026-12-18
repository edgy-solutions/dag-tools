"""A GraphQL reader that can only send this package's query constants."""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, Optional

from dag_tools.datahub_audit import queries

Transport = Callable[[str, bytes, Dict[str, str]], Dict[str, Any]]


class ReadError(RuntimeError):
    """The catalog could not be read. Never carries the token."""


class _RefuseRedirects(urllib.request.HTTPRedirectHandler):
    """A redirect is refused, not followed: urllib would carry the Authorization
    header to wherever the server points, which may be another host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        raise ReadError(f"HTTP {code}: the GraphQL endpoint redirected; give the final address")


def _urllib_transport(timeout: float) -> Transport:
    opener = urllib.request.build_opener(_RefuseRedirects)

    def send(url: str, body: bytes, headers: Dict[str, str]) -> Dict[str, Any]:
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        try:
            with opener.open(req, timeout=timeout) as resp:
                raw = resp.read()
        except ReadError:
            raise
        except urllib.error.HTTPError as exc:
            raise ReadError(f"HTTP {exc.code} from the GraphQL endpoint") from None
        except (urllib.error.URLError, OSError) as exc:
            raise ReadError(f"could not reach the GraphQL endpoint: {type(exc).__name__}") from None
        try:
            parsed = json.loads(raw)
        except ValueError:
            raise ReadError("the GraphQL endpoint did not return JSON") from None
        if not isinstance(parsed, dict):
            raise ReadError("the GraphQL endpoint did not return a JSON object")
        return parsed

    return send


def default_transport_factory(timeout: float) -> Transport:
    """Module-level hook: tests replace this to inject a fake transport."""
    return _urllib_transport(timeout)


class GraphQLReader:
    def __init__(
        self,
        server: str,
        token: Optional[str],
        path: str = "/api/graphql",
        transport: Optional[Transport] = None,
        timeout: float = 60,
        max_rps: float = 2.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_rps <= 0:
            raise ValueError("max_rps must be greater than 0")
        self._interval = 1.0 / max_rps
        self._clock = clock
        self._sleep = sleep
        self._last: Optional[float] = None
        scheme = urllib.parse.urlsplit(server).scheme.lower()
        if scheme not in ("http", "https"):
            # urllib also opens file:// and ftp:// addresses; this reader talks to a GMS only.
            raise ValueError("the server address must start with http:// or https://")
        self._url = server.rstrip("/") + "/" + path.lstrip("/")
        self._token = token
        self._transport = transport or default_transport_factory(timeout)

    def read(self, query: str, variables: Dict[str, Any]) -> Dict[str, Any]:
        # Identity, not equality: only the module's own constants may be sent.
        if not any(query is q for q in queries.READ_QUERIES):
            raise ValueError("refused: not a read query of dag_tools.datahub_audit.queries")
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        if self._last is not None:
            wait = self._interval - (self._clock() - self._last)
            if wait > 0:
                self._sleep(wait)
        self._last = self._clock()
        body = json.dumps({"query": query, "variables": variables}).encode()
        try:
            response = self._transport(self._url, body, headers)
        except ReadError:
            raise
        except Exception as exc:  # noqa: BLE001 - transport failures become ReadError
            raise ReadError(f"transport failed: {type(exc).__name__}") from None
        if not isinstance(response, dict):
            raise ReadError("the GraphQL endpoint did not return a JSON object")
        errors = response.get("errors")
        if errors:
            first = errors[0]
            msg = first.get("message") if isinstance(first, dict) else str(first)
            msg = str(msg)
            if self._token:
                msg = msg.replace(self._token, "***")
            raise ReadError(f"GraphQL error: {msg}")
        data = response.get("data")
        if not isinstance(data, dict):
            raise ReadError("the GraphQL response has no data")
        return data
