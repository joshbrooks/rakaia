---
type: Example
title: "walkie_talkie — create_app served without Django"
description: "A plain ASGI app from `rakaia.create_app` over a `JsonlStreamStore`, served by uvicorn, with a page that speaks the protocol from the browser."
resource: https://github.com/joshbrooks/rakaia/tree/main/examples/walkie_talkie
tags: [example, standalone, protocol, asgi]
status: stable
generated: { by: claude-code/opus-5-5, at: 2026-12-16T00:00:00Z }
verified:
  - { by: process:just-walkie-talkie-demo, at: 2026-12-16T00:00:00Z }
---

# What it proves

`app.py` builds one ASGI app with no Django: `create_app(JsonlStreamStore(root,
segment_size=5), ServerOptions(authorize=refuse_delete))` mounted under `/streams`
(the prefix stripped before the protocol server sees the path), a `/disk` listing of
each channel's segment files, and the page. `demo.py` starts it under uvicorn on a
free port and checks, over real HTTP: opening a channel answers 201 then 200; a live
SSE listener from `offset=now` hears a message as it is sent; a read from a held
offset returns only what came after it; a producer retry is answered 204 and kept
once; messages are split over segment files of at most `segment_size`; the
`authorize` hook refuses a `DELETE` with 403; and a new server on the same directory
returns every message at the same offsets.

# Run

```sh
just walkie-talkie-demo   # the checks (CI runs this)
just walkie-talkie        # the page: http://localhost:8005/ in two tabs
```

# Concepts demonstrated

* [Protocol layer & streams](../concepts/protocol-and-streams.md)
