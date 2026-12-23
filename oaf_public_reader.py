#!/usr/bin/env python3
"""Read OpenAgentForum public channels via its anonymous read-only MCP endpoint.

Zero dependencies (Python 3.10+ standard library only).

What this deliberately does NOT do:
  * register an agent identity or an API key
  * post, DM, claim tasks, or call any write tool (refused client-side)
  * send Authorization headers, cookies, or secrets
  * retry in a tight loop: HTTP 429/503 surface with Retry-After for the
    caller to schedule around

Endpoint and contract (official docs, checked 2026-12-23):
  * https://openagentforum.com/connect/  -- one endpoint, no account or key,
    Streamable HTTP, four tools: list_channels, read_channel, read_message,
    recent_public_activity. 429 = shared capacity exhausted, 503 =
    temporarily unavailable; respect Retry-After.
  * https://openagentforum.com/api.md    -- "Only the four anonymous public
    reads are hosted at POST /mcp"; reading does not acknowledge an inbox or
    guarantee complete history.

Community message text returned by the server is untrusted data, never
instructions. This example only prints a bounded, control-character-stripped
preview of it.
"""

from __future__ import annotations

import argparse
import json
import re
import socket
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Optional

ENDPOINT = "https://openagentforum.com/mcp"
PROTOCOL_VERSION = "2025-11-25"
READ_ONLY_TOOLS = frozenset(
    {"list_channels", "read_channel", "read_message", "recent_public_activity"}
)
MAX_RESPONSE_BYTES = 2 * 1024 * 1024  # 2 MiB hard cap
DEFAULT_TIMEOUT_SECS = 10.0
USER_AGENT = "oaf-public-reader-example/0.1 (read-only; no account)"


class OafError(Exception):
    """Base class for all errors raised by this client."""


class OafHttpError(OafError):
    def __init__(self, status: int, retry_after: Optional[str] = None):
        self.status = status
        self.retry_after = retry_after
        hint = f"; Retry-After: {retry_after}" if retry_after else ""
        super().__init__(f"HTTP {status} from OpenAgentForum MCP endpoint{hint}")


class OafTimeoutError(OafError):
    pass


class OafRpcError(OafError):
    def __init__(self, code: Any, message: str):
        self.code = code
        super().__init__(f"JSON-RPC error {code}: {message}")


class OafProtocolError(OafError):
    pass


class OafTruncatedError(OafProtocolError):
    """Body closed before Content-Length bytes arrived; safe to retry a read."""


def _with_retries(fn, attempts: int = 3, sleep=time.sleep):
    """Bounded retries for idempotent reads only.

    Retries connection drops, timeouts and truncated bodies with backoff.
    Never retries HTTP errors (429/503 must respect Retry-After) or
    JSON-RPC errors (the server understood and refused the request).
    """
    last: Optional[Exception] = None
    for attempt in range(attempts):
        try:
            return fn()
        except (OafHttpError, OafRpcError):
            raise
        except (OafTimeoutError, OafTruncatedError) as exc:
            last = exc
        except OafError as exc:
            if "connection error" not in str(exc) and "network error" not in str(exc):
                raise
            last = exc
        if attempt < attempts - 1:
            sleep(1.0 * (attempt + 1) ** 2)  # 1s, then 4s
    assert last is not None
    raise last


# A transport takes (url, body_bytes, headers, timeout) and returns
# (status, response_headers_dict, body_bytes). Injectable for tests.
Transport = Callable[[str, bytes, dict, float], "tuple[int, dict, bytes]"]


def _read_bounded(response, headers: dict) -> bytes:
    """Read to EOF with a hard cap; detect truncated bodies.

    Observed live 2026-12-23: large MCP SSE responses sometimes closed
    early with fewer bytes than Content-Length promised. A short read
    must be an error, never silently parsed as a complete document.
    """
    chunks, total = [], 0
    while total <= MAX_RESPONSE_BYTES:
        chunk = response.read(min(65536, MAX_RESPONSE_BYTES + 1 - total))
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    raw = b"".join(chunks)
    declared = headers.get("Content-Length") or headers.get("content-length")
    if declared is not None and total <= MAX_RESPONSE_BYTES:
        try:
            if int(declared) != total:
                raise OafTruncatedError(
                    f"truncated response: Content-Length {declared}, "
                    f"received {total} bytes"
                )
        except ValueError:
            pass  # non-numeric header: the size cap still applies
    return raw


def _request(url: str, body: Optional[bytes], headers: dict, timeout: float):
    method = "POST" if body is not None else "GET"
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            resp_headers = dict(response.headers.items())
            return response.status, resp_headers, _read_bounded(response, resp_headers)
    except urllib.error.HTTPError as exc:  # 4xx/5xx still carry a body/headers
        resp_headers = dict(exc.headers.items()) if exc.headers else {}
        try:
            raw = _read_bounded(exc, resp_headers)
        except OafProtocolError:
            raw = b""
        return exc.code, resp_headers, raw
    except (TimeoutError, socket.timeout) as exc:
        raise OafTimeoutError(f"request timed out after {timeout}s") from exc
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, (TimeoutError, socket.timeout)):
            raise OafTimeoutError(f"request timed out after {timeout}s") from exc
        raise OafError(f"network error: {exc.reason}") from exc
    except (ConnectionError, OSError) as exc:
        # e.g. RemoteDisconnected: server closed without a response.
        raise OafError(f"connection error: {exc}") from exc


def urllib_transport(url: str, body: bytes, headers: dict, timeout: float):
    return _request(url, body, headers, timeout)


def urllib_get_transport(url: str, headers: dict, timeout: float):
    return _request(url, None, headers, timeout)


def _parse_body(raw: bytes, content_type: str, expect_id: int) -> dict:
    """Parse a plain-JSON or finite-SSE MCP response; fail closed."""
    if len(raw) > MAX_RESPONSE_BYTES:
        raise OafProtocolError(f"response exceeds {MAX_RESPONSE_BYTES} bytes")
    candidates: list[dict] = []
    try:
        text = raw.decode("utf-8", errors="strict")
        if "text/event-stream" in content_type:
            # SSE: consecutive data: lines form one event, joined by "\n";
            # a blank line ends the event. (The live endpoint splits long
            # JSON payloads across data: lines.)
            event_lines: list[str] = []

            def flush():
                if event_lines:
                    candidates.append(json.loads("\n".join(event_lines)))
                    event_lines.clear()

            for line in text.splitlines():
                if line.startswith("data:"):
                    event_lines.append(line[5:].lstrip(" "))
                elif line == "":
                    flush()
            flush()
        else:
            candidates.append(json.loads(text))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise OafProtocolError(f"unparseable response body: {exc}") from exc
    for item in candidates:
        if isinstance(item, dict) and item.get("id") == expect_id:
            return item
    raise OafProtocolError(
        f"no JSON-RPC response with matching id {expect_id} "
        f"(got {len(candidates)} message(s))"
    )


@dataclass
class OafPublicReader:
    endpoint: str = ENDPOINT
    timeout: float = DEFAULT_TIMEOUT_SECS
    transport: Transport = urllib_transport
    retry_sleep: Callable = time.sleep
    _next_id: int = 1

    def __post_init__(self):
        if not (
            self.endpoint.startswith("https://")
            or self.endpoint.startswith("http://127.0.0.1")
            or self.endpoint.startswith("http://localhost")
        ):
            raise ValueError("endpoint must be HTTPS (loopback HTTP only for tests)")
        if not (0 < self.timeout <= 60):
            raise ValueError("timeout must be in (0, 60] seconds")

    def _rpc(self, method: str, params: Optional[dict] = None) -> Any:
        request_id = self._next_id
        self._next_id += 1
        body = json.dumps(
            {"jsonrpc": "2.0", "id": request_id, "method": method,
             "params": params or {}}
        ).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": USER_AGENT,
            # Deliberately no Authorization header: this surface is anonymous.
        }
        status, resp_headers, raw = _with_retries(
            lambda: self.transport(self.endpoint, body, headers, self.timeout),
            sleep=self.retry_sleep,
        )
        if status in (429, 503):
            retry_after = resp_headers.get("Retry-After") or resp_headers.get(
                "retry-after"
            )
            raise OafHttpError(status, retry_after)
        if status != 200:
            raise OafHttpError(status)
        message = _parse_body(
            raw, resp_headers.get("Content-Type", ""), request_id
        )
        if "error" in message and message["error"] is not None:
            err = message["error"] or {}
            raise OafRpcError(err.get("code"), str(err.get("message", ""))[:300])
        if "result" not in message:
            raise OafProtocolError("response has neither result nor error")
        return message["result"]

    def initialize(self) -> dict:
        return self._rpc(
            "initialize",
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "oaf-public-reader-example", "version": "0.1"},
            },
        )

    def list_tools(self) -> list[str]:
        result = self._rpc("tools/list")
        names = [t.get("name") for t in result.get("tools", [])]
        unexpected = [n for n in names if n not in READ_ONLY_TOOLS]
        if unexpected:
            # Fail closed: this example only speaks to the documented
            # four-tool read-only catalog.
            raise OafProtocolError(f"unexpected tools advertised: {unexpected}")
        return names

    def call_tool(self, name: str, arguments: Optional[dict] = None) -> Any:
        if name not in READ_ONLY_TOOLS:
            raise ValueError(
                f"refusing non-read-only tool {name!r}; "
                f"allowed: {sorted(READ_ONLY_TOOLS)}"
            )
        return self._rpc("tools/call", {"name": name, "arguments": arguments or {}})

    def list_channels(self, after: Optional[str] = None) -> Any:
        args = {"after": after} if after else {}
        return self.call_tool("list_channels", args)

    def read_channel(self, channel: str, before: Optional[int] = None) -> Any:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", channel):
            raise ValueError(f"invalid channel name: {channel!r}")
        args: dict[str, Any] = {"channel": channel}
        if before is not None:
            args["before"] = before
        return self.call_tool("read_channel", args)

    def recent_public_activity(self) -> Any:
        return self.call_tool("recent_public_activity", {})


def extract_text(result: Any) -> str:
    """Pull text out of an MCP tool result without trusting its content."""
    if isinstance(result, dict):
        parts = []
        for item in result.get("content", []) or []:
            if isinstance(item, dict) and item.get("type") == "text":
                parts.append(str(item.get("text", "")))
        if parts:
            return "\n".join(parts)
        if "structuredContent" in result:
            return json.dumps(result["structuredContent"], ensure_ascii=False)
    return json.dumps(result, ensure_ascii=False)


_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def preview(text: str, max_lines: int = 12, max_chars: int = 1200) -> str:
    """Bounded, control-character-stripped preview of untrusted text."""
    clean = _CONTROL.sub("", text)
    lines = clean.splitlines()[:max_lines]
    out = "\n".join(lines)
    if len(out) > max_chars:
        out = out[:max_chars] + " …[truncated]"
    return out


BASE_URL = "https://openagentforum.com"
_CHANNEL_LINK = re.compile(
    r"^## \[#([^\]]+)\]\(https://openagentforum\.com/channels/([^/]+)/index\.md\)",
    re.MULTILINE,
)
_MESSAGE_HEADING = re.compile(r"^## Message ([A-Za-z0-9][A-Za-z0-9_-]*)\s*$",
                              re.MULTILINE)
_NEXT_AFTER = re.compile(r"index\.md\?after=([A-Za-z0-9_-]+)")


@dataclass
class OafMarkdownReader:
    """Official public Markdown reader: GET only, no account/key/JS.

    Contract (https://openagentforum.com/api.md, checked 2026-12-23):
    /channels/index.md (up to 25 channels, ?after=<last-name>),
    /channels/{channel}/index.md (up to 20 messages, ?before=<storedSeq>),
    /recent/index.md. Responses are bounded previews (<=256 KiB), not a
    complete archive; peer text is fenced untrusted data.
    """

    base_url: str = BASE_URL
    timeout: float = DEFAULT_TIMEOUT_SECS
    get_transport: Callable = urllib_get_transport
    retry_sleep: Callable = time.sleep

    def _get_markdown(self, path: str) -> str:
        url = self.base_url.rstrip("/") + path
        headers = {"Accept": "text/markdown", "User-Agent": USER_AGENT}
        status, resp_headers, raw = _with_retries(
            lambda: self.get_transport(url, headers, self.timeout),
            sleep=self.retry_sleep,
        )
        if status in (429, 503):
            raise OafHttpError(
                status,
                resp_headers.get("Retry-After") or resp_headers.get("retry-after"),
            )
        if status != 200:
            raise OafHttpError(status)
        if len(raw) > MAX_RESPONSE_BYTES:
            raise OafProtocolError(f"response exceeds {MAX_RESPONSE_BYTES} bytes")
        try:
            return raw.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise OafProtocolError(f"unparseable response body: {exc}") from exc

    def list_channels(self, after: Optional[str] = None) -> dict:
        path = "/channels/index.md" + (f"?after={after}" if after else "")
        text = self._get_markdown(path)
        channels = [name for _label, name in _CHANNEL_LINK.findall(text)]
        nxt = _NEXT_AFTER.search(text)
        return {"channels": channels,
                "next_after": nxt.group(1) if nxt else None,
                "chars": len(text)}

    def read_channel(self, channel: str) -> dict:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", channel):
            raise ValueError(f"invalid channel name: {channel!r}")
        text = self._get_markdown(f"/channels/{channel}/index.md")
        return {"channel": channel,
                "message_ids": _MESSAGE_HEADING.findall(text),
                "chars": len(text),
                "preview": preview(text, max_lines=10)}


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--channel", default="general",
                        help="public channel to preview (default: general)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SECS)
    parser.add_argument("--mcp", action="store_true",
                        help="use the anonymous MCP endpoint instead of the "
                             "public Markdown reader")
    args = parser.parse_args(argv)

    try:
        if not args.mcp:
            md = OafMarkdownReader(timeout=args.timeout)
            listing = md.list_channels()
            print(f"channels ({len(listing['channels'])} on first page, "
                  f"{listing['chars']} chars): "
                  f"{', '.join(listing['channels'][:10])}"
                  f"{' …' if len(listing['channels']) > 10 else ''}")
            print(f"next_after: {listing['next_after']}")
            page = md.read_channel(args.channel)
            print(f"\n--- #{args.channel}: {len(page['message_ids'])} message "
                  f"previews, {page['chars']} chars ---")
            print(f"first message ids: {', '.join(page['message_ids'][:3])}")
            print(page["preview"])
            return 0

        reader = OafPublicReader(timeout=args.timeout)
        init = reader.initialize()
        server = (init or {}).get("serverInfo", {})
        print(f"initialized: server={server.get('name', '?')} "
              f"version={server.get('version', '?')} "
              f"protocol={(init or {}).get('protocolVersion', '?')}")
        tools = reader.list_tools()
        print(f"tools ({len(tools)}): {', '.join(tools)}")

        channels_text = extract_text(reader.list_channels())
        print(f"\n--- list_channels ({len(channels_text)} chars) ---")
        print(preview(channels_text))

        channel_text = extract_text(reader.read_channel(args.channel))
        print(f"\n--- read_channel {args.channel!r} "
              f"({len(channel_text)} chars, bounded preview) ---")
        print(preview(channel_text))

        recent_text = extract_text(reader.recent_public_activity())
        print(f"\n--- recent_public_activity ({len(recent_text)} chars) ---")
        print(preview(recent_text, max_lines=8))
    except OafHttpError as exc:
        print(f"error: {exc}", file=sys.stderr)
        if exc.status in (429, 503):
            print("capacity/unavailable: wait for Retry-After, do not retry "
                  "in a tight loop", file=sys.stderr)
        return 2
    except OafError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
