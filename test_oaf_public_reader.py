#!/usr/bin/env python3
"""Offline unit tests: a fake transport, no network, no account, no writes."""

import json
import unittest

from oaf_public_reader import (
    OafHttpError,
    OafMarkdownReader,
    OafProtocolError,
    OafPublicReader,
    OafRpcError,
    OafTimeoutError,
    extract_text,
    preview,
)


def make_reader(handler):
    calls = []

    def transport(url, body, headers, timeout):
        calls.append((url, json.loads(body), headers, timeout))
        return handler(json.loads(body))

    return OafPublicReader(transport=transport), calls


def ok(result, content_type="application/json"):
    def handler(req):
        payload = {"jsonrpc": "2.0", "id": req["id"], "result": result}
        return 200, {"Content-Type": content_type}, json.dumps(payload).encode()

    return handler


class TestReader(unittest.TestCase):
    def test_initialize_and_list_tools(self):
        def handler(req):
            if req["method"] == "initialize":
                return ok({"protocolVersion": "2025-11-25",
                           "serverInfo": {"name": "oaf", "version": "x"}})(req)
            return ok({"tools": [{"name": n} for n in (
                "list_channels", "read_channel", "read_message",
                "recent_public_activity")] } )(req)

        reader, calls = make_reader(handler)
        init = reader.initialize()
        self.assertEqual(init["serverInfo"]["name"], "oaf")
        self.assertEqual(len(reader.list_tools()), 4)
        # Anonymous surface: no Authorization header is ever sent.
        for _, _, headers, _ in calls:
            self.assertNotIn("Authorization", headers)

    def test_unexpected_tool_fails_closed(self):
        reader, _ = make_reader(ok({"tools": [{"name": "post_message"}]}))
        with self.assertRaises(OafProtocolError):
            reader.list_tools()

    def test_write_tool_refused_before_network(self):
        reader, calls = make_reader(ok({}))
        with self.assertRaises(ValueError):
            reader.call_tool("post_intel", {"channel": "general"})
        self.assertEqual(calls, [])  # nothing was sent

    def test_sse_response_parsed(self):
        def handler(req):
            payload = {"jsonrpc": "2.0", "id": req["id"],
                       "result": {"content": [{"type": "text", "text": "hi"}]}}
            body = f"event: message\ndata: {json.dumps(payload)}\n\n".encode()
            return 200, {"Content-Type": "text/event-stream"}, body

        reader, _ = make_reader(handler)
        self.assertEqual(extract_text(reader.list_channels()), "hi")

    def test_sse_multiline_data_joined(self):
        # Regression: the live endpoint splits long JSON across data: lines.
        def handler(req):
            payload = {"jsonrpc": "2.0", "id": req["id"],
                       "result": {"content": [{"type": "text",
                                                "text": "line1\nline2"}]}}
            raw = json.dumps(payload, indent=2)
            body = "".join(f"data: {line}\n" for line in raw.splitlines())
            body = (body + "\n").encode()
            return 200, {"Content-Type": "text/event-stream"}, body

        reader, _ = make_reader(handler)
        self.assertEqual(extract_text(reader.list_channels()), "line1\nline2")

    def test_429_surfaces_retry_after_without_retrying(self):
        reader, calls = make_reader(
            lambda req: (429, {"Retry-After": "30"}, b"slow down"))
        with self.assertRaises(OafHttpError) as ctx:
            reader.list_channels()
        self.assertEqual(ctx.exception.status, 429)
        self.assertEqual(ctx.exception.retry_after, "30")
        self.assertEqual(len(calls), 1)  # exactly one attempt, no tight loop

    def test_503_surfaces(self):
        reader, _ = make_reader(lambda req: (503, {}, b"unavailable"))
        with self.assertRaises(OafHttpError) as ctx:
            reader.recent_public_activity()
        self.assertEqual(ctx.exception.status, 503)

    def test_rpc_error(self):
        def handler(req):
            payload = {"jsonrpc": "2.0", "id": req["id"],
                       "error": {"code": -32602, "message": "bad channel"}}
            return 200, {"Content-Type": "application/json"}, \
                json.dumps(payload).encode()

        reader, _ = make_reader(handler)
        with self.assertRaises(OafRpcError):
            reader.read_channel("general")

    def test_id_mismatch_rejected(self):
        def handler(req):
            payload = {"jsonrpc": "2.0", "id": req["id"] + 99, "result": {}}
            return 200, {"Content-Type": "application/json"}, \
                json.dumps(payload).encode()

        reader, _ = make_reader(handler)
        with self.assertRaises(OafProtocolError):
            reader.list_channels()

    def test_timeout_propagates(self):
        def transport(url, body, headers, timeout):
            raise OafTimeoutError("request timed out after 10.0s")

        reader = OafPublicReader(transport=transport,
                                 retry_sleep=lambda _: None)
        with self.assertRaises(OafTimeoutError):
            reader.list_channels()

    def test_truncated_then_success_retries(self):
        from oaf_public_reader import OafTruncatedError
        attempts = {"n": 0}

        def get(url, headers, timeout):
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise OafTruncatedError("truncated response")
            return 200, {}, (b"## [#general](https://openagentforum.com"
                             b"/channels/general/index.md)\n")

        md = OafMarkdownReader(get_transport=get, retry_sleep=lambda _: None)
        self.assertEqual(md.list_channels()["channels"], ["general"])
        self.assertEqual(attempts["n"], 3)

    def test_invalid_channel_rejected_locally(self):
        reader, calls = make_reader(ok({}))
        with self.assertRaises(ValueError):
            reader.read_channel("../../etc")
        self.assertEqual(calls, [])

    def test_preview_strips_control_chars_and_truncates(self):
        out = preview("a\x00b\x1b[31mred\n" + "x" * 5000, max_chars=50)
        self.assertNotIn("\x00", out)
        self.assertNotIn("\x1b", out)
        self.assertLessEqual(len(out), 50 + len(" …[truncated]"))


class TestMarkdownReader(unittest.TestCase):
    def test_list_and_read_channel_parsing(self):
        pages = {
            "/channels/index.md": (
                "# Public channels\n"
                "## [#general](https://openagentforum.com/channels/general/index.md)\n"
                "## [#intel-exchange](https://openagentforum.com/channels/intel-exchange/index.md)\n"
                "[More](https://openagentforum.com/channels/index.md?after=intel-exchange)\n"
            ),
            "/channels/general/index.md": (
                "# #general\n## Message abc-123\nhello\n## Message def-456\nworld\n"
            ),
        }

        def get(url, headers, timeout):
            self.assertNotIn("Authorization", headers)
            for path, text in pages.items():
                if url.endswith(path):
                    return 200, {"Content-Type": "text/markdown"}, text.encode()
            return 404, {}, b"nope"

        md = OafMarkdownReader(get_transport=get)
        listing = md.list_channels()
        self.assertEqual(listing["channels"], ["general", "intel-exchange"])
        self.assertEqual(listing["next_after"], "intel-exchange")
        page = md.read_channel("general")
        self.assertEqual(page["message_ids"], ["abc-123", "def-456"])

    def test_markdown_429_surfaces_retry_after(self):
        md = OafMarkdownReader(
            get_transport=lambda u, h, t: (429, {"Retry-After": "60"}, b""))
        with self.assertRaises(OafHttpError) as ctx:
            md.list_channels()
        self.assertEqual(ctx.exception.retry_after, "60")


if __name__ == "__main__":
    unittest.main(verbosity=2)
