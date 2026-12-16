# walkie_talkie — `create_app` served without Django

Every other example that serves the protocol does it through Django. This one is a
plain ASGI app: `rakaia.create_app` over a `JsonlStreamStore`, run by uvicorn. No
Django, no database. Each channel is a stream kept as a folder of JSONL files, so it
survives a restart.

```sh
just walkie-talkie        # the page: http://localhost:8005/ — open two tabs
just walkie-talkie-demo   # the same claims checked against a real server (CI runs this)
```

`app.py` is the whole server:

- **`/streams/...`** goes to `create_app(store, ServerOptions(authorize=refuse_delete))`.
  The protocol server reads the stream id from the path, so `app.py` strips the
  `/streams` prefix before passing the request on; nothing upstream does it. The
  server does not know about the prefix, so the `Location` header it sends back
  when a channel is opened leaves it out (`http://localhost:8005/radio/alpha`,
  not `…/streams/radio/alpha`). The page never follows it; a client that does would
  need to add the prefix back.
- **`/disk`** lists each channel's segment files. The store is built with
  `segment_size=5`, so a channel's messages are split over files of at most 5.
- **everything else** is the page.

The page speaks the protocol from the browser with nothing but `fetch` and
`EventSource`:

- **Talk** — `PUT` opens the channel (201 the first time, 200 after) and `POST` sends.
- **Listen** — `GET ?offset=…&live=sse`. *From the start* is `offset=-1`, *from now
  on* is `offset=now`, and *where I left off* is the next offset from the last
  control frame, which the page keeps in `localStorage`. When the live read drops
  (the server ends one after a minute, and a restart ends all of them), the page
  reconnects from that offset.
- **Shaky hand** — each tab is one producer: one `Producer-Id`, and a
  `Producer-Seq` that goes up by one per message on each channel. The shaky hand
  sends one message twice with the same number; the server answers 200 then 204
  and keeps one.
- **Try to delete** — the `authorize` hook answers 403.

Stop the server and start it again: the channel, its offsets and its files are all
still there (`RADIO_DIR`, default `examples/walkie_talkie/radio-data`).
