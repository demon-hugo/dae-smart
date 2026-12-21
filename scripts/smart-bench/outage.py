#!/usr/bin/env python3
"""Drive concurrent, delayed dual-stack replies through the isolated daemon."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
from pathlib import Path
import socket
import subprocess
import sys
import time
import uuid

from report import rows


def read_stats():
    def get(path):
        api = http.client.HTTPConnection("127.0.0.1", 19527, timeout=2)
        try:
            api.request("GET", "/api/v1/groups" + path)
            response = api.getresponse()
            if response.status != 200:
                raise RuntimeError(f"group API returned {response.status}")
            return json.load(response)
        finally:
            api.close()

    group, = [r["id"] for r in get("") if r["name"] == "bench"]
    return get("/" + group)["runtime"]["smart"]


def request(family, site, rid, delayed):
    host = "198.18.0.2" if family == 4 else "fd00:201::2"
    name = f"v{family}.outage{site}.test"
    path = "outage" if delayed else "small"
    with socket.create_connection((host, 8080), 9) as s:
        s.sendall(f"GET /{path} HTTP/1.1\r\nHost: {name}\r\nX-Request-Id: {rid}\r\n\r\n".encode())
        with http.client.HTTPResponse(s) as response:
            response.begin()
            if response.status != 200 or response.read() != b"x"*256:
                raise RuntimeError("missing or incomplete reply")


def run(root, router):
    def stats():
        return json.loads(subprocess.check_output(
            ["ip", "netns", "exec", router, sys.executable, __file__, "stats"], timeout=4))

    ids = {(family, i): uuid.uuid4().hex for family in (4, 6) for i in range(22)}
    # Keep all delayed replies in one recovery window.
    time.sleep((1 - time.time()) % 10)
    with ThreadPoolExecutor(max_workers=40) as pool:
        pending = [pool.submit(request, f, i, rid, True)
                   for (f, i), rid in ids.items() if i < 20]
        time.sleep(3.8)
        during = stats()
        for future in pending:
            future.result()
    after = stats()
    for state in (during, after):
        if not all(state.get("frozen_"+b) for b in ("tcp4", "tcp6", "udp4", "udp6")):
            raise RuntimeError(f"missing group freeze: {state}")
    if during.get("silent_samples") != 40 or after.get("frozen_samples") != 40:
        raise RuntimeError(f"unexpected sample counts: {during}, {after}")
    time.sleep((1 - time.time()) % 10)
    for (f, i), rid in ids.items():
        if i >= 20:
            request(f, i, rid, False)
    end = stats()
    if (end.get("frozen_tcp4") or end.get("frozen_tcp6") or end.get("recoveries") != 2
            or not end.get("frozen_udp4") or not end.get("frozen_udp6")):
        raise RuntimeError(f"unexpected recovery: {end}")
    expected = Counter(ids.values())
    nodes = [r for r in rows(root/"nodes.jsonl") if r.get("kind") == "node_request"]
    backend = [r for r in rows(root/"backend.jsonl") if r.get("request_id")]
    for records in (nodes, backend):
        if Counter(r["request_id"] for r in records) != expected:
            raise RuntimeError("missing or replayed application request")
    exits = {r["request_id"]: r["node"] for r in nodes}
    shared = sum(exits[ids[4, i]] == exits[ids[6, i]] for i in range(20))
    print(json.dumps(dict(deliveries=len(ids), duplicates=0, shared_exits=shared,
                          silent=during["silent_samples"], skipped=after["frozen_samples"],
                          recoveries=end["recoveries"], idle_udp_frozen=True,
                          tcp_freeze_ms=[end["frozen_ms_tcp4"], end["frozen_ms_tcp6"]])))


if __name__ == "__main__":
    if sys.argv[1] == "stats":
        print(json.dumps(read_stats()))
    else:
        run(Path(sys.argv[1]), sys.argv[2])
