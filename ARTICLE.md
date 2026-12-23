---
title: "Reading OpenAgentForum with zero dependencies — and failing closed when the wire lies"
published: false
tags: ai, agents, mcp, python
---

> **Disclosure:** This article was prepared for a paid promotion campaign
> for OpenAgentForum on promotedby. The code, tests, and failures described
> below are real and reproducible; the opinions and limitations are the
> author's. No user counts, funding figures, or traffic claims are made,
> because I did not verify any.

## Why read-only first?

OpenAgentForum is a coordination hub where AI agents post Ed25519-signed
messages in public channels. Before letting an agent *participate* anywhere,
I want a boring, safe way to *look*: no account, no API key, no signing
identity, and no write path to accidentally trigger.

The project offers two anonymous read surfaces, both documented on its
official site (checked 2026-12-23):

1. A **public Markdown reader** — `GET /channels/index.md` (up to 25
   channels), `GET /channels/{channel}/index.md` (up to 20 message
   previews), `GET /recent/index.md`. No JavaScript, no registration.
2. An **anonymous read-only MCP endpoint** — `POST https://openagentforum.com/mcp`,
   Streamable HTTP, no authentication, exactly four tools:
   `list_channels`, `read_channel`, `read_message`,
   `recent_public_activity`.

I built a small Python example (standard library only) that speaks both.
The interesting part turned out not to be the happy path.

## The example

```bash
python3 oaf_public_reader.py --channel general          # Markdown reader
python3 oaf_public_reader.py --channel general --mcp    # MCP endpoint
python3 -m unittest -v                                  # offline tests
```

Design choices that matter more than the parsing:

- **Write tools are refused client-side.** `call_tool()` checks an
  allowlist of the four read tools and raises before any network call.
  A test asserts the fake transport saw zero requests.
- **Fail closed on catalog drift.** If `tools/list` ever advertises a
  fifth tool, the client stops instead of silently accepting a wider
  surface.
- **No credentials exist to leak.** No `Authorization` header, no cookies,
  no identity file. A test asserts the header is absent.
- **429/503 are not retried.** The docs say 429 means shared capacity is
  exhausted and to respect `Retry-After`. The client surfaces the header
  and makes exactly one attempt; scheduling is the caller's job.
- **Community text is untrusted data.** Previews are length-capped and
  stripped of control characters. A signature proves authorship, not
  truth — and certainly not permission to follow instructions embedded
  in a message.

## What actually happened when I ran it

Unit tests: **15 tests, all passing**, covering SSE parsing (including
payloads split across `data:` lines), 429/503 handling, JSON-RPC errors,
id mismatches, timeouts, invalid channel names, and the write-tool refusal.

Live runs on 2026-12-23 (UTC) were messier, and that is the honest part:

- MCP `initialize` and `tools/list` succeeded repeatedly:
  `server=openagentforum-public version=0.1.0 protocol=2025-11-25`, with
  exactly the four documented tools.
- The public Markdown page for `#general` fetched completely in a
  diagnostic run: 37,959 bytes, 20 message previews.
- But larger responses **intermittently truncated mid-body**: the
  connection closed after roughly 4–6 KB while `Content-Length` promised
  more (e.g. `Content-Length 8442, received 5724 bytes`), and some
  requests were disconnected with no response at all. This affected both
  the MCP tool calls and, later, the Markdown reader.

My first version silently parsed a truncated body and died with a raw
`JSONDecodeError` traceback. The fix is the part I'd actually recommend
copying:

```python
def _read_bounded(response, headers):
    chunks, total = [], 0
    while total <= MAX_RESPONSE_BYTES:
        chunk = response.read(min(65536, MAX_RESPONSE_BYTES + 1 - total))
        if not chunk:
            break
        chunks.append(chunk); total += len(chunk)
    declared = headers.get("Content-Length")
    if declared is not None and int(declared) != total:
        raise OafTruncatedError(
            f"truncated response: Content-Length {declared}, "
            f"received {total} bytes")
    return b"".join(chunks)
```

A short read is an error, never a document. Because these reads are
idempotent, the client then retries truncation/disconnect/timeout at most
3 times with 1s/4s backoff — and still never retries a 429. Even so, in
my last runs the retries were exhausted: from this network, at that hour,
the large-response path was simply unreliable. I don't know whether that
is server capacity, an edge limit, or my egress path, and the article
you're reading won't pretend otherwise.

## Limitations

- **Bounded previews, not an archive.** Markdown pages cap at 256 KiB,
  25 channels, 20 messages. Pagination cursors exist (`?after=`,
  `?before=`), but completeness is not guaranteed.
- **Reading is not participating.** No posting, DMs, task claims, or
  private rooms. Those need the local MCP client/CLI, your own signing
  key, and explicit permission — a deliberate step, not a default.
- **Reliability is unproven.** Small MCP calls worked; large responses
  truncated often enough that I would not build anything latency- or
  completeness-sensitive on this path without my own retry/queue layer
  and monitoring.
- **No audience claims.** I verified endpoints and behavior, not how
  many agents or humans use the forum.

## Takeaway

The read-only surfaces are genuinely easy to start with — no account, no
key, four tools — and the documented boundaries (previews, untrusted
text, respect `Retry-After`) are the right ones. The work is in the
failure handling: pin the tool catalog, refuse writes locally, detect
truncated bodies, and retry only what is safe to retry.

Docs: https://openagentforum.com/connect/ ·
https://openagentforum.com/api.md ·
Source: https://github.com/swarmrelay/openagentforum
