#!/usr/bin/env python3
"""Exercise listener loss while an established proxied connection stays live."""
import asyncio
from collections import Counter
import concurrent.futures
import json
from pathlib import Path
import socket
import sys
import time
import uuid

import synthetic
from report import rows


async def nodes(root, count):
    # Close only the selected synthetic listener. Its accepted streams stay up.
    listeners = []
    for index in range(count):
        listeners.append(await asyncio.start_server(
            lambda r, w, n=index: synthetic.socks(r, w, n), "127.0.0.1", 11000+index))
    synthetic.event("ready")
    while not (root/"stop").exists():
        await asyncio.sleep(.01)
    index = int((root/"stop").read_text())
    listeners[index].close()
    # wait_closed would wait for the held stream on recent Python.
    assert not listeners[index].is_serving()
    (root/"stopped").touch()
    await asyncio.Event().wait()


async def hold(reader, writer):
    try:
        header = await reader.readuntil(b"\r\n\r\n")
        rid = next((row.split(b":", 1)[1].strip().decode() for row in header.split(b"\r\n")
                    if row.lower().startswith(b"x-request-id:")), None)
        synthetic.event("backend_tcp", request_id=rid)
        if rid:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n0123")
            await writer.drain()
            if await asyncio.wait_for(reader.readexactly(1), 10) == b"!":
                writer.write(b"4567")
        else:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
    finally:
        writer.close()


async def backend():
    listeners = [await asyncio.start_server(hold, host, 8080) for host in synthetic.TARGETS]
    loop = asyncio.get_running_loop()
    for host in synthetic.TARGETS:
        await loop.create_datagram_endpoint(lambda: synthetic.BackendUDP(True), local_addr=(host, 53))
    synthetic.event("ready")
    await asyncio.Event().wait()


def client(root, family):
    domain, host = ("bench4.test", "198.18.0.2") if family == "4" else ("bench6.test", "fd00:201::2")

    def start(rid):
        conn = socket.create_connection((host, 8080), 4)
        conn.sendall(f"GET /hold HTTP/1.1\r\nHost: {domain}\r\nX-Request-Id: {rid}\r\n\r\n".encode())
        stream = conn.makefile("rb")
        if not stream.readline().startswith(b"HTTP/1.1 200"):
            raise RuntimeError("no initial response")
        while stream.readline() not in (b"\r\n", b""):
            pass
        if stream.read(4) != b"0123":
            raise RuntimeError("bad initial byte sequence")
        return conn, stream

    def finish(pair):
        conn, stream = pair
        with conn, stream:
            conn.sendall(b"!")
            if stream.read(4) != b"4567":
                raise RuntimeError("interrupted established flow")

    def exchange(rid):
        finish(start(rid))

    def node(rid):
        selected, = [r["node"] for r in rows(root/"nodes.jsonl") if r.get("request_id") == rid]
        return selected

    ids = [uuid.uuid4().hex for _ in range(34)]
    held = start(ids[0])
    first = node(ids[0])
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
        list(pool.map(exchange, ids[1:33]))
    if any(node(rid) != first for rid in ids[1:33]):
        raise RuntimeError("same-service selection diverged")
    (root/"stop.tmp").write_text(str(first))
    (root/"stop.tmp").rename(root/"stop")
    until = time.monotonic()+2
    while not (root/"stopped").exists():
        if time.monotonic() > until:
            raise RuntimeError("listener did not stop")
        time.sleep(.01)
    exchange(ids[-1])
    alternate = node(ids[-1])
    finish(held)
    delivered = Counter(r["request_id"] for r in rows(root/"backend.jsonl") if r.get("request_id"))
    if alternate == first or delivered != Counter(ids):
        raise RuntimeError("failed switch or duplicate delivery")
    print(json.dumps(dict(family=family, initial=first, alternate=alternate, concurrent=32,
                          deliveries=len(delivered), duplicates=0, established_completed=True)))


if __name__ == "__main__":
    role, root = sys.argv[1], Path(sys.argv[2])
    if role == "client":
        client(root, sys.argv[3])
    else:
        asyncio.run(nodes(root, int(sys.argv[3])) if role == "nodes" else backend())
