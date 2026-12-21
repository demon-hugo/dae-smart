#!/usr/bin/env python3
"""DNS, direct routing and live reload in an isolated synthetic topology."""
import asyncio
import ipaddress
import json
from pathlib import Path
import socket
import struct
import subprocess
import sys
import uuid

import fault
import synthetic
from report import rows


async def direct(reader, writer):
    try:
        data = await reader.readuntil(b"\r\n\r\n")
        rid, = [row.split(b":", 1)[1].strip().decode() for row in data.split(b"\r\n")
                if row.lower().startswith(b"x-request-id:")]
        synthetic.event("direct", request_id=rid, peer=writer.get_extra_info("peername")[0])
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\ndirect")
        await writer.drain()
    finally:
        writer.close()


async def serve():
    servers = [await asyncio.start_server(direct, host, 8080)
               for host in ("198.18.0.3", "fd00:201::3")]
    await fault.backend()


def lookup(v6, stage):
    # The client queries a nonexistent resolver. Only daemon DNS interception
    # can return a matching answer from the configured synthetic upstream.
    qtype = 28 if v6 else 1
    name = f"dns-{stage}-{uuid.uuid4().hex[:10]}".encode()
    wire = bytes([len(name)]) + name + b"\x04test\0" + struct.pack("!HH", qtype, 1)
    ident = uuid.uuid4().bytes[:2]
    query = ident + b"\x01\x00\x00\x01" + bytes(6) + wire
    target = "fd00:201::53" if v6 else "198.18.0.53"
    expected = "fd00:201::2" if v6 else "198.18.0.2"
    with socket.socket(socket.AF_INET6 if v6 else socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(4)
        s.connect((target, 53))
        s.send(query)
        data = s.recv(4096)
    if (len(data) < 12 or data[:2] != ident or not data[2] & 128 or data[3] & 15
            or data[6:8] != b"\0\1" or wire not in data or not data.endswith(ipaddress.ip_address(expected).packed)):
        raise RuntimeError("unexpected DNS answer")
    return expected


def client(root, family, binary, pid, config, policy):
    v6 = family == "6"
    host = "fd00:201::2" if v6 else "198.18.0.2"
    local = "fd00:201::3" if v6 else "198.18.0.3"
    expected_peer = "fd00:200::2" if v6 else "10.200.0.2"
    domain = "bench6.test" if v6 else "bench4.test"
    results = []

    def exchange(stage):
        answer = lookup(v6, stage)
        direct_id, proxy_id = uuid.uuid4().hex, uuid.uuid4().hex
        with socket.create_connection((local, 8080), 4) as conn:
            conn.sendall(f"GET / HTTP/1.1\r\nHost: local.test\r\nX-Request-Id: {direct_id}\r\n\r\n".encode())
            with conn.makefile("rb") as reader:
                if reader.read().split(b"\r\n\r\n")[-1] != b"direct":
                    raise RuntimeError("direct response mismatch")
        conn = socket.create_connection((host, 8080), 8)
        conn.sendall(f"GET /hold HTTP/1.1\r\nHost: {domain}\r\nX-Request-Id: {proxy_id}\r\n\r\n".encode())
        reader = conn.makefile("rb")
        if not reader.readline().startswith(b"HTTP/1.1 200"):
            raise RuntimeError("proxy did not respond")
        while reader.readline() not in (b"\r\n", b""):
            pass
        if reader.read(4) != b"0123":
            raise RuntimeError("bad initial sequence")
        proxy = list(rows(root/"nodes.jsonl"))
        backend = list(rows(root/"backend.jsonl"))
        peer, = [r["peer"] for r in backend if r.get("request_id") == direct_id]
        if peer != expected_peer or any(r.get("request_id") == direct_id for r in proxy):
            raise RuntimeError("direct flow not delivered from client")
        node, = [r["node"] for r in proxy if r.get("request_id") == proxy_id]
        if sum(r.get("request_id") == proxy_id for r in backend) != 1:
            raise RuntimeError("missing or duplicate backend delivery")
        results.append(dict(stage=stage, dns=answer, direct=True, node=node))
        return conn, reader

    def finish(pair):
        conn, reader = pair
        with conn, reader:
            conn.sendall(b"!")
            if reader.read(4) != b"4567":
                raise RuntimeError("broken relay across reload")

    held = exchange("before")
    text = config.read_text()
    start = text.index("node {\n")+len("node {\n")
    stop = text.index("}\n", start)
    config.write_text(text[:start]+"".join(reversed(text[start:stop].splitlines(True)))+text[stop:])
    subprocess.run([binary, "validate", "-c", str(config)], check=True, stdout=sys.stderr)
    subprocess.run([binary, "reload", pid], check=True, timeout=20, stdout=sys.stderr)
    finish(held)
    finish(exchange("after"))
    if policy == "smart" and results[0]["node"] != results[1]["node"]:
        raise RuntimeError("service identity changed on node reorder")
    print(json.dumps(dict(policy=policy, family=family, held_completed=True, stages=results)))


if __name__ == "__main__":
    if sys.argv[1] == "backend":
        asyncio.run(serve())
    else:
        client(Path(sys.argv[2]), *sys.argv[3:6], Path(sys.argv[6]), sys.argv[7])
