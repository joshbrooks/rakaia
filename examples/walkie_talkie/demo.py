"""`just walkie-talkie-demo`: the walkie-talkie's claims, checked against a real server.

Starts `app.build()` under uvicorn on a free port with a fresh directory, then
speaks the protocol over HTTP the way the page does: open a channel, talk,
listen live over SSE, come back from an offset, send a retry, try to delete,
and restart the server on the same files. Each step raises on a false claim.
"""

from __future__ import annotations

import json
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import uvicorn

sys.path.insert(0, str(Path(__file__).parent))
from app import SEGMENT_SIZE, build

CHANNEL = "/streams/radio/alpha"
JSON = {"content-type": "application/json"}


class Server:
    """`app.build(root)` served by uvicorn in a thread, on a free local port."""

    def __init__(self, root: str) -> None:
        # Bind here and hand uvicorn the socket, so no other process can take
        # the port between choosing it and serving on it.
        self.socket = socket.socket()
        self.socket.bind(("127.0.0.1", 0))
        self.port = self.socket.getsockname()[1]
        config = uvicorn.Config(build(root), lifespan="off", log_level="warning")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(
            target=self.server.run, kwargs={"sockets": [self.socket]}, daemon=True
        )

    def __enter__(self) -> httpx.Client:
        self.thread.start()
        deadline = time.monotonic() + 10
        while not self.server.started:
            if not self.thread.is_alive() or time.monotonic() > deadline:
                raise SystemExit("FAILED: the server did not start")
            time.sleep(0.02)
        self.client = httpx.Client(base_url=f"http://127.0.0.1:{self.port}")
        return self.client

    def __exit__(self, *exc: object) -> None:
        self.client.close()
        self.server.should_exit = True
        self.thread.join(timeout=10)
        self.socket.close()


def check(ok: bool, claim: str, detail: Any = "") -> None:
    if not ok:
        raise SystemExit(f"FAILED: {claim} {detail}")
    print(f"  {claim} ✓")


def say(client: httpx.Client, who: str, text: str, **producer: str) -> httpx.Response:
    headers = JSON | {f"Producer-{k.title()}": v for k, v in producer.items()}
    return client.post(
        CHANNEL, content=json.dumps({"from": who, "text": text}), headers=headers
    )


def read(client: httpx.Client, offset: str) -> tuple[list[dict[str, Any]], str]:
    r = client.get(CHANNEL, params={"offset": offset})
    return r.json(), r.headers["stream-next-offset"]


def _offset_after(client: httpx.Client, n: int) -> str:
    """The offset a listener holds after hearing `n` messages: the next offset
    of the SSE control frame that follows message `n`."""
    url = str(client.base_url.join(CHANNEL))
    with httpx.stream("GET", url, params={"offset": "-1", "live": "sse"}) as r:
        seen = 0
        for line in r.iter_lines():
            if line.startswith("event: data"):
                seen += 1
            elif line.startswith("data:") and seen == n and "streamNextOffset" in line:
                return json.loads(line[5:])["streamNextOffset"]
    raise SystemExit("FAILED: the live read ended early")


def hear_live(port: int, heard: list[dict[str, Any]], ready: threading.Event) -> None:
    """Listen from now on over SSE until one message arrives, as the page does."""
    url = f"http://127.0.0.1:{port}{CHANNEL}"
    with httpx.stream("GET", url, params={"offset": "now", "live": "sse"}) as r:
        event = None
        for line in r.iter_lines():
            if line.startswith("event:"):
                event = line.split(":", 1)[1].strip()
                ready.set()  # the first control frame: we are on air
            elif line.startswith("data:") and event == "data":
                heard.extend(json.loads(line[5:]))
                return


def main() -> None:
    root = tempfile.mkdtemp(prefix="walkie-")
    print("1. A plain ASGI server, no Django")
    with Server(root) as client:
        port = client.base_url.port
        assert port is not None
        page = client.get("/")
        check("Walkie-talkie" in page.text, "the page is served from the same app")
        opened = [client.put(CHANNEL, headers=JSON).status_code for _ in range(2)]
        check(opened == [201, 200], "opening a channel twice: 201 then 200", opened)

        print("2. Talking and listening")
        say(client, "Ruru", "said before anyone tuned in")
        heard: list[dict[str, Any]] = []
        ready = threading.Event()
        listener = threading.Thread(target=hear_live, args=(port, heard, ready))
        listener.start()
        check(ready.wait(5), "a live listener is on air (SSE)")
        say(client, "Kea", "anyone there?")
        listener.join(timeout=5)
        check(
            heard == [{"from": "Kea", "text": "anyone there?"}],
            "tuned in from now on, it hears the next message and not the one before",
            heard,
        )
        for n in range(2, 8):
            say(client, "Tui", f"message {n}")
        everything, tail = read(client, "-1")
        texts = [m["text"] for m in everything]
        check(
            texts
            == ["said before anyone tuned in", "anyone there?"]
            + [f"message {n}" for n in range(2, 8)],
            "the channel holds all 8 messages, in the order they were sent",
            texts,
        )

        print("3. Coming back from an offset")
        # A listener that heard 3 messages kept the offset after the third. The
        # server hands that out as the next offset of a read that stops there.
        _, after_three = read(client, "-1")
        resumed, _ = read(client, after_three)
        check(resumed == [], "at the tail there is nothing new")
        three = client.get(CHANNEL, params={"offset": "-1"}).json()[:3]
        mark = _offset_after(client, len(three))
        resumed, _ = read(client, mark)
        check(
            [m["text"] for m in resumed] == [f"message {n}" for n in range(3, 8)],
            f"coming back with offset {int(mark)} hears only the 5 it missed",
            resumed,
        )

        print("4. A shaky hand: the same message sent twice")
        twice = [
            say(client, "Weka", "over", id="weka-1", epoch="0", seq="0").status_code
            for _ in range(2)
        ]
        everything, tail = read(client, "-1")
        check(
            twice == [200, 204] and len(everything) == 9,
            "a producer retry is answered 204 and kept once",
            twice,
        )

        print("5. On disk")
        files = client.get("/disk").json()["/radio/alpha"]
        lines = [f["lines"] for f in files]
        check(
            sum(lines) == 9 and len(files) == 2 and max(lines) <= SEGMENT_SIZE,
            f"9 messages are split over two files of at most {SEGMENT_SIZE}",
            files,
        )
        refused = client.delete(CHANNEL)
        check(
            refused.status_code == 403 and b"kept" in refused.content,
            "the access check refuses to delete a channel",
            refused.status_code,
        )

    print("6. Restarting the server")
    with Server(root) as client:
        again, again_tail = read(client, "-1")
        check(
            again == everything and again_tail == tail,
            "a new server on the same files hears every message, same offsets",
        )
    print("All walkie-talkie checks passed ✓")


if __name__ == "__main__":
    main()
