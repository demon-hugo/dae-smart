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

BUCKETS = ("tcp4", "tcp6", "udp4", "udp6")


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


def udp_request(family, host, rid):
    payload = rid.encode() + b"x"*992
    family_sock = socket.AF_INET6 if family == 6 else socket.AF_INET
    with socket.socket(family_sock, socket.SOCK_DGRAM) as s:
        s.settimeout(5)
        s.sendto(payload, (host, 9000))
        reply, _ = s.recvfrom(2048)
    if reply != payload:
        raise RuntimeError("missing or corrupted UDP echo")
    return payload[:64].hex()


def wait_window():
    time.sleep((1 - time.time()) % 10)


def _ms(state, bucket, name):
    return int(state.get(f"{name}_{bucket}", 0) or 0)


def validate_freeze(state, active=(), idle=(), recovered=()):
    active, idle, recovered = set(active), set(idle), set(recovered)
    if (active & idle or active & recovered or idle & recovered or
            active | idle | recovered != set(BUCKETS)):
        raise RuntimeError(f"invalid freeze stage buckets: {active}, {idle}, {recovered}")
    for bucket in BUCKETS:
        frozen = bool(state.get("frozen_" + bucket))
        frozen_idle = bool(state.get("frozen_idle_" + bucket))
        frozen_active = bool(state.get("frozen_active_" + bucket))
        if frozen and frozen_idle:
            raise RuntimeError(f"active and idle freeze overlap: {bucket}: {state}")
        if frozen_active != frozen:
            raise RuntimeError(f"active freeze markers mismatch: {bucket}: {state}")
        total = _ms(state, bucket, "frozen_ms")
        idle_ms = _ms(state, bucket, "frozen_idle_ms")
        active_ms = _ms(state, bucket, "frozen_active_ms")
        if total != idle_ms + active_ms:
            raise RuntimeError(f"freeze time not conserved: {bucket}: {state}")
        if bucket in active and not (frozen and frozen_active and not frozen_idle):
            raise RuntimeError(f"missing active freeze: {bucket}: {state}")
        if bucket in idle and not (not frozen and frozen_idle and not frozen_active):
            raise RuntimeError(f"missing idle freeze: {bucket}: {state}")
        if bucket in recovered and (frozen or frozen_idle or frozen_active):
            raise RuntimeError(f"unexpected freeze: {bucket}: {state}")


def run(root, router):
    def stats():
        return json.loads(subprocess.check_output(
            ["ip", "netns", "exec", router, sys.executable, __file__, "stats"], timeout=4))

    ids = {(family, i): uuid.uuid4().hex for family in (4, 6) for i in range(22)}
    # Keep all delayed replies in one recovery window.
    wait_window()
    with ThreadPoolExecutor(max_workers=40) as pool:
        pending = [pool.submit(request, f, i, rid, True)
                   for (f, i), rid in ids.items() if i < 20]
        time.sleep(3.8)
        during = stats()
        validate_freeze(during, active=("tcp4", "tcp6"), idle=("udp4", "udp6"))
        if during.get("silent_samples") != 40:
            raise RuntimeError(f"unexpected silent sample count: {during}")
        for future in pending:
            future.result()
    after = stats()
    validate_freeze(after, active=("tcp4", "tcp6"), idle=("udp4", "udp6"))
    if after.get("frozen_samples") != 40:
        raise RuntimeError(f"unexpected frozen sample count: {after}")
    for bucket in ("udp4", "udp6"):
        if _ms(after, bucket, "frozen_idle_ms") < _ms(during, bucket, "frozen_idle_ms"):
            raise RuntimeError(f"idle freeze time went backwards: {bucket}: {during} -> {after}")

    wait_window()
    for (f, i), rid in ids.items():
        if i >= 20:
            request(f, i, rid, False)
    tcp_recovered = stats()
    validate_freeze(tcp_recovered, idle=("udp4", "udp6"), recovered=("tcp4", "tcp6"))
    if tcp_recovered.get("recoveries") != 2:
        raise RuntimeError(f"unexpected TCP recovery: {tcp_recovered}")
    for bucket in ("udp4", "udp6"):
        if _ms(tcp_recovered, bucket, "frozen_idle_ms") < _ms(after, bucket, "frozen_idle_ms"):
            raise RuntimeError(f"idle UDP time went backwards: {bucket}: {after} -> {tcp_recovered}")

    # First UDP activity converts both idle UDP freezes to active without
    # recovering them; responses during the freeze are still skipped.
    udp_first = {}
    for family, host in ((4, "198.18.0.2"), (6, "fd00:201::2")):
        udp_first[(family, 0)] = udp_request(family, host, uuid.uuid4().hex)
    time.sleep(.05)
    udp_active = stats()
    validate_freeze(udp_active, active=("udp4", "udp6"), recovered=("tcp4", "tcp6"))
    if udp_active.get("recoveries") != 2:
        raise RuntimeError(f"UDP recovered without a second window: {udp_active}")
    if udp_active.get("frozen_samples") != after.get("frozen_samples") + len(udp_first):
        raise RuntimeError(f"unexpected UDP frozen samples: {udp_active}")
    for bucket in ("udp4", "udp6"):
        if _ms(udp_active, bucket, "frozen_idle_ms") < _ms(tcp_recovered, bucket, "frozen_idle_ms"):
            raise RuntimeError(f"UDP idle time lost on activity: {bucket}: {tcp_recovered} -> {udp_active}")
        if _ms(udp_active, bucket, "frozen_idle_ms") <= 0 or _ms(udp_active, bucket, "frozen_active_ms") <= 0:
            raise RuntimeError(f"UDP active/idle intervals missing: {bucket}: {udp_active}")

    # A different destination IP is a distinct domainless site identity and
    # supplies the second window of evidence required for UDP recovery.
    wait_window()
    udp_second = {}
    for family, host in ((4, "198.18.0.4"), (6, "fd00:201::4")):
        udp_second[(family, 1)] = udp_request(family, host, uuid.uuid4().hex)
    udp_recovered = stats()
    validate_freeze(udp_recovered, recovered=("tcp4", "tcp6", "udp4", "udp6"))
    if udp_recovered.get("recoveries") != 4:
        raise RuntimeError(f"unexpected UDP recovery: {udp_recovered}")
    if udp_recovered.get("frozen_samples") != udp_active.get("frozen_samples"):
        raise RuntimeError(f"post-recovery UDP counted as frozen: {udp_recovered}")
    for bucket in ("udp4", "udp6"):
        if _ms(udp_recovered, bucket, "frozen_idle_ms") != _ms(udp_active, bucket, "frozen_idle_ms"):
            raise RuntimeError(f"UDP idle time changed after activity: {bucket}: {udp_active} -> {udp_recovered}")
        if _ms(udp_recovered, bucket, "frozen_active_ms") < _ms(udp_active, bucket, "frozen_active_ms"):
            raise RuntimeError(f"UDP active time went backwards: {bucket}: {udp_active} -> {udp_recovered}")

    expected = Counter(ids.values())
    expected_udp = Counter({**udp_first, **udp_second}.values())
    node_rows = list(rows(root/"nodes.jsonl"))
    backend_rows = list(rows(root/"backend.jsonl"))
    checks = (
        ("proxy TCP", [r for r in node_rows if r.get("kind") == "node_request"], expected),
        ("proxy UDP", [r for r in node_rows
                       if r.get("kind") == "node_udp" and r.get("port") == 9000], expected_udp),
        ("backend TCP", [r for r in backend_rows if r.get("kind") == "backend_tcp"], expected),
        ("backend UDP", [r for r in backend_rows if r.get("kind") == "backend_udp"], expected_udp),
    )
    for name, records, want in checks:
        if Counter(r["request_id"] for r in records if r.get("request_id")) != want:
            raise RuntimeError(f"missing or replayed application request at {name}")
    exits = {r["request_id"]: r["node"] for r in node_rows if r.get("kind") == "node_request"}
    if any(ids[4, i] not in exits or ids[6, i] not in exits for i in range(20)):
        raise RuntimeError("missing site exit evidence")
    shared = sum(exits[ids[4, i]] == exits[ids[6, i]] for i in range(20))
    if shared != 20:
        raise RuntimeError(f"shared exits {shared}/20")
    print(json.dumps(dict(
        deliveries=len(ids), duplicates=0, shared_exits=shared, shared_exits_checked=20,
        udp_deliveries=len(expected_udp), silent=during["silent_samples"],
        skipped=after["frozen_samples"], recoveries=udp_recovered["recoveries"],
        tcp_recoveries=tcp_recovered["recoveries"],
        udp_recoveries=udp_recovered["recoveries"] - tcp_recovered["recoveries"],
        idle_udp_frozen=True, udp_active=True, udp_recovered=True,
        tcp_freeze_ms=[tcp_recovered["frozen_ms_tcp4"], tcp_recovered["frozen_ms_tcp6"]],
        udp_freeze_ms=[udp_recovered["frozen_ms_udp4"], udp_recovered["frozen_ms_udp6"]],
    )))


if __name__ == "__main__":
    if sys.argv[1] == "stats":
        print(json.dumps(read_stats()))
    else:
        run(Path(sys.argv[1]), sys.argv[2])
