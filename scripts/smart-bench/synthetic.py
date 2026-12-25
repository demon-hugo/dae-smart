#!/usr/bin/env python3
"""Local-only synthetic SOCKS5 nodes, HTTP/DNS/UDP backend, and load client."""
import argparse
import asyncio
import concurrent.futures
import ipaddress
import json
import re
import os
import socket
import struct
import threading
import time
import uuid

TARGETS = {"198.18.0.2", "fd00:201::2"}
BACKEND_PORTS = {53, 8080, 9000}
counts = {"tcp": 0, "udp": 0, "bytes": 0}
HIST_SUBDIVISIONS = 32
HIST_METRICS = ("connect_ms", "post_connect_ms", "transfer_ms", "response_ms", "total_ms")


def histogram_bucket(ms):
    if ms is None:
        return None
    us = int(max(0.0, float(ms))*1000.0)
    if us <= 0:
        return 0
    exponent = us.bit_length()-1
    sub = ((us-(1 << exponent))*HIST_SUBDIVISIONS) >> exponent
    return exponent*HIST_SUBDIVISIONS+sub+1


def event(kind, **fields):
    print(json.dumps({"time": time.time(), "kind": kind, **fields}), flush=True)


def allowed(host, port):
    return host in TARGETS and port in BACKEND_PORTS


def pack_addr(host, port):
    address = ipaddress.ip_address(host)
    return bytes([1 if address.version == 4 else 4]) + address.packed + struct.pack("!H", port)


async def read_addr(reader, atyp):
    if atyp == 1:
        host = socket.inet_ntop(socket.AF_INET, await reader.readexactly(4))
    elif atyp == 4:
        host = socket.inet_ntop(socket.AF_INET6, await reader.readexactly(16))
    elif atyp == 3:
        host = (await reader.readexactly((await reader.readexactly(1))[0])).decode()
        if host.startswith(("v4.outage", "v6.outage")) and host.endswith(".test"):
            host = "fd00:201::2" if host.startswith("v6.") else "198.18.0.2"
        if host in ("bench.test", "bench4.test", "bench6.test"):
            host = "fd00:201::2" if host == "bench6.test" else "198.18.0.2"
        elif re.fullmatch(r"bench[46]-[0-9]{1,5}\.test", host):
            host = "fd00:201::2" if host.startswith("bench6-") else "198.18.0.2"
    else:
        raise ValueError("address type")
    return host, struct.unpack("!H", await reader.readexactly(2))[0]


class RelayUDP(asyncio.DatagramProtocol):
    def __init__(self, node):
        self.client = None
        self.node = node

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, peer):
        try:
            if data[:3] != b"\0\0\0":
                return
            atyp = data[3]
            size = {1: 4, 4: 16}[atyp]
            host = socket.inet_ntop(socket.AF_INET if atyp == 1 else socket.AF_INET6, data[4:4+size])
            port = struct.unpack("!H", data[4+size:6+size])[0]
            if not allowed(host, port):
                return
            self.client = peer
            event("node_udp", node=self.node, target=host, port=port, request_id=data[6+size:6+size+64].hex())
            asyncio.create_task(self.exchange(data[6+size:], host, port, peer))
        except (KeyError, ValueError, struct.error):
            return

    async def exchange(self, data, host, port, peer):
        family = socket.AF_INET6 if ":" in host else socket.AF_INET
        with socket.socket(family, socket.SOCK_DGRAM) as conn:
            conn.setblocking(False)
            loop = asyncio.get_running_loop()
            try:
                await loop.sock_sendto(conn, data, (host, port))
                reply, address = await asyncio.wait_for(loop.sock_recvfrom(conn, 65536), 3)
                self.transport.sendto(b"\0\0\0" + pack_addr(address[0], address[1]) + reply, peer)
            except (OSError, asyncio.TimeoutError):
                pass


class DownloadFault:
    """Serial fault cases only. Delay beyond the first chunk, never the handshake."""
    def __init__(self, mode):
        self.mode = mode
        self.initial_node = None
        self.requests = 0

    def delay(self, node=None):
        self.requests += 1
        if self.requests == 1:
            self.initial_node = node
        limited = self.mode == "limited" or node == self.initial_node
        return .85 if self.requests > 3 and limited else .1


async def socks(reader, writer, node, fault=None):
    other = None
    transport = None
    try:
        ver, n = await reader.readexactly(2)
        if ver != 5 or 0 not in await reader.readexactly(n):
            return
        writer.write(b"\5\0")
        await writer.drain()
        ver, command, _, atyp = await reader.readexactly(4)
        host, port = await read_addr(reader, atyp)
        if command == 3:
            # Two relay sockets allow an IPv4 SOCKS server to proxy IPv6 data.
            loop = asyncio.get_running_loop()
            family = socket.AF_INET6 if ":" in host else socket.AF_INET
            bind = "::" if family == socket.AF_INET6 else "0.0.0.0"
            transport, _ = await loop.create_datagram_endpoint(
                lambda: RelayUDP(node), local_addr=(bind, 0), family=family)
            addr = transport.get_extra_info("sockname")
            reply_host = "::1" if family == socket.AF_INET6 else "127.0.0.1"
            writer.write(b"\5\0\0" + pack_addr(reply_host, addr[1]))
            await writer.drain()
            await reader.read()
            return
        if command != 1 or not allowed(host, port):
            writer.write(b"\5\2\0\1" + b"\0"*6)
            await writer.drain()
            return
        rr, other = await asyncio.open_connection(host, port)
        event("node_tcp", node=node, target=host, port=port)
        writer.write(b"\5\0\0\1" + b"\0"*6)
        await writer.drain()

        download_delay = 0

        async def copy(src, dst):
            nonlocal download_delay
            header = b""
            reported = False
            try:
                while data := await src.read(65536):
                    if src is reader and not reported:
                        header = (header+data)[:4096]
                        if b"\r\n\r\n" in header:
                            rid = next((r.split(b":", 1)[1].strip().decode()
                                        for r in header.split(b"\r\n")
                                        if r.lower().startswith(b"x-request-id:")), None)
                            if rid:
                                if fault is not None:
                                    download_delay = fault.delay(node)
                                event("node_request", node=node, request_id=rid)
                            reported = True
                    dst.write(data)
                    await dst.drain()
                    if src is rr and download_delay:
                        await asyncio.sleep(download_delay)
                        download_delay = 0
            finally:
                dst.close()
        await asyncio.gather(copy(reader, other), copy(rr, writer), return_exceptions=True)
    except (OSError, ValueError, asyncio.IncompleteReadError):
        pass
    finally:
        if transport:
            transport.close()
        if other:
            other.close()
        writer.close()


async def http(reader, writer, fault=None):
    try:
        request = await reader.readuntil(b"\r\n\r\n")
        line = request.split(b"\r\n", 1)[0]
        parts = line.split()
        if len(parts) < 2:
            return
        size = {b"/large": 2 << 20, b"/stream": 32 << 20}.get(parts[1], 256)
        rid = next((r.split(b":", 1)[1].strip().decode() for r in request.split(b"\r\n")
                    if r.lower().startswith(b"x-request-id:")), None)
        event("backend_tcp", request_id=rid, size=size)
        if parts[1] == b"/outage":
            await asyncio.sleep(5)
        response_id = f"X-Request-Id: {rid}\r\n" if rid is not None else ""
        writer.write(f"HTTP/1.1 200 OK\r\nContent-Length: {size}\r\n{response_id}Connection: close\r\n\r\n".encode())
        if not line.startswith(b"HEAD"):
            for index in range((size+65535)//65536):
                chunk = min(size, 65536)
                writer.write(b"x"*chunk)
                size -= chunk
                await writer.drain()
                if index == 0 and rid and fault is not None:
                    await asyncio.sleep(fault.delay())
    except (OSError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
        pass
    finally:
        writer.close()


class BackendUDP(asyncio.DatagramProtocol):
    def __init__(self, dns=False):
        self.dns = dns

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, peer):
        if self.dns:
            if len(data) < 12:
                return
            # Preserve the single question, return a fixed local A/AAAA answer.
            end = 12
            while end < len(data) and data[end]:
                end += data[end]+1
            end += 5
            if end > len(data):
                return
            qtype = struct.unpack("!H", data[end-4:end-2])[0]
            address = ipaddress.ip_address("fd00:201::2" if qtype == 28 else "198.18.0.2").packed
            data = (data[:2] + b"\x81\x80\0\1\0\1\0\0\0\0" + data[12:end] +
                    b"\xc0\x0c" + struct.pack("!HHIH", qtype, 1, 30, len(address)) + address)
        else:
            event("backend_udp", request_id=data[:64].hex())
        self.transport.sendto(data, peer)


async def serve(args):
    loop = asyncio.get_running_loop()
    servers = []
    fault = DownloadFault(args.speed_check) if args.speed_check else None
    if args.role == "nodes":
        for node in range(args.nodes):
            servers.append(await asyncio.start_server(
                lambda r, w, n=node: socks(r, w, n, fault), "127.0.0.1", 11000+node,
                backlog=args.listen_backlog))
    else:
        for host in TARGETS:
            servers.append(await asyncio.start_server(lambda r, w: http(r, w, fault), host, 8080,
                                                      backlog=args.listen_backlog))
            for port in (53, 9000):
                await loop.create_datagram_endpoint(lambda p=port: BackendUDP(p == 53),
                                                    local_addr=(host, port))
    event("ready", role=args.role)
    await asyncio.Event().wait()


def udp_request(conn, host, rid):
    started = time.perf_counter()
    payload = rid.encode() + b"x"*992
    conn.sendto(payload, (host, 9000))
    reply = conn.recv(2048)
    if reply != payload:
        raise ValueError("UDP payload mismatch")
    now = time.perf_counter()
    return {"connect_ms": None, "response_ms": (now-started)*1000,
            "total_ms": (now-started)*1000, "bytes": len(reply),
            "request_id": payload[:64].hex()}


def request(host, workload, timeout, source_port=None, wait_eof=False, sites=1, udp_conn=None):
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    rid = uuid.uuid4().hex
    if workload == "udp":
        if udp_conn is not None:
            return udp_request(udp_conn, host, rid)
        with socket.socket(family, socket.SOCK_DGRAM) as conn:
            conn.settimeout(timeout)
            return udp_request(conn, host, rid)
    started = time.perf_counter()
    with socket.socket(family, socket.SOCK_STREAM) as conn:
        conn.settimeout(timeout)
        if source_port is not None:
            conn.bind(("::" if family == socket.AF_INET6 else "0.0.0.0", source_port))
        try:
            conn.connect((host, 8080))
        except socket.timeout as exc:
            raise TimeoutError(f"TCP connect timeout, request={rid}, source_port={conn.getsockname()[1]}") from exc
        connected = time.perf_counter()
        path = "/" + workload
        domain = "bench6.test" if family == socket.AF_INET6 else "bench4.test"
        if sites > 1:
            site = source_port % sites
            domain = f"{domain[:-5]}-{site}.test"
            rid = f"{site}-{rid}"
        conn.sendall(f"GET {path} HTTP/1.1\r\nHost: {domain}\r\nX-Request-Id: {rid}\r\nConnection: close\r\n\r\n".encode())
        try:
            first = conn.recv(65536)
        except socket.timeout as exc:
            raise TimeoutError(f"TCP first reply timeout, request={rid}, source_port={conn.getsockname()[1]}") from exc
        first_at = time.perf_counter()
        response = first
        total = len(first)
        while b"\r\n\r\n" not in response:
            chunk = conn.recv(65536)
            if not chunk or total > 65536:
                raise ValueError("missing HTTP header")
            total += len(chunk)
            response += chunk
        header = response.split(b"\r\n\r\n", 1)[0]
        length = int(next(row.split(b":", 1)[1] for row in header.split(b"\r\n")
                          if row.lower().startswith(b"content-length:")))
        returned_id = next((row.split(b":", 1)[1].strip().decode() for row in header.split(b"\r\n")
                            if row.lower().startswith(b"x-request-id:")), None)
        if returned_id != rid:
            raise ValueError("HTTP response request ID mismatch")
        body_bytes = total-len(header)-4
        initial = response[len(header)+4:]
        if initial.count(120) != len(initial):
            raise ValueError("HTTP response content mismatch")
        while body_bytes < length:
            chunk = conn.recv(min(length-body_bytes, 65536))
            if not chunk:
                break
            if chunk.count(120) != len(chunk):
                raise ValueError("HTTP response content mismatch")
            body_bytes += len(chunk)
        expected = {"small": 256, "large": 2 << 20, "stream": 32 << 20}[workload]
        if not header.startswith(b"HTTP/1.1 200") or body_bytes != length or length != expected:
            raise ValueError("HTTP status or length mismatch")
        if wait_eof and conn.recv(1):
            raise ValueError("unexpected bytes after HTTP response")
        return {"connect_ms": (connected-started)*1000, "response_ms": (first_at-started)*1000,
                "total_ms": (time.perf_counter()-started)*1000, "bytes": body_bytes,
                "request_id": rid}


def port_pairs(host, after_expiry=False):
    # Fresh request ID for each exchange. Observe a peer-initiated close on
    # the first socket, then compare a new flow with the same or a fresh tuple.
    def attempt(phase, port):
        try:
            request(host, "small", 2.5, port, wait_eof=True)
        except TimeoutError as exc:
            if not str(exc).startswith("TCP connect timeout"):
                raise
            event("pair", phase=phase, port=port, result="connect_timeout")
            return False
        event("pair", phase=phase, port=port, result="ok")
        return True

    ports = range(21000, 21004)
    if after_expiry:
        for port in ports:
            attempt("after_expiry", port)
        return
    for port in ports:
        if not attempt("initial", port):
            raise RuntimeError("initial connection failed")
    time.sleep(.5)
    for port in ports:
        phases = [("reuse", port), ("fresh", port+100)]
        if port % 2:
            phases.reverse()
        for phase, p in phases:
            if not attempt(phase, p) and phase == "fresh":
                raise RuntimeError("fresh control failed")


def load(args):
    deadline = time.monotonic()+args.seconds
    lock = threading.Lock()
    successes = errors = total_bytes = 0
    samples = []
    error_examples = []
    ports = iter(range(*args.port_range)) if args.port_range else None
    id_stream = open(args.id_stream, "w", encoding="utf-8") if args.id_stream else None
    wall_started = time.time()
    started = time.monotonic()

    def worker():
        nonlocal successes, errors, total_bytes
        local_samples = []
        local_hist = {name: {} for name in HIST_METRICS}
        local_seconds = {}
        udp_conn = None
        if args.reuse_udp and args.workload == "udp":
            family = socket.AF_INET6 if ":" in args.host else socket.AF_INET
            udp_conn = socket.socket(family, socket.SOCK_DGRAM)
            udp_conn.settimeout(args.timeout)
        try:
            while time.monotonic() < deadline:
                if args.workload not in ("large", "stream") and args.interval:
                    time.sleep(args.interval)
                    if time.monotonic() >= deadline:
                        break
                port = next(ports, None) if ports is not None else None
                if ports is not None and port is None:
                    raise RuntimeError("source port range exhausted, shorten the test")
                try:
                    result = request(args.host, args.workload, args.timeout, port, sites=args.sites,
                                     udp_conn=udp_conn)
                    now_mono = time.monotonic()
                    metrics = {"response_ms": result["response_ms"], "total_ms": result["total_ms"]}
                    if result["connect_ms"] is not None:
                        metrics.update(connect_ms=result["connect_ms"],
                                       post_connect_ms=result["response_ms"]-result["connect_ms"],
                                       transfer_ms=result["total_ms"]-result["response_ms"])
                    for name, value in metrics.items():
                        bucket = histogram_bucket(value)
                        if bucket is not None:
                            local_hist[name][bucket] = local_hist[name].get(bucket, 0)+1
                    second = int(now_mono-started)
                    local_seconds[second] = local_seconds.get(second, 0)+1
                    with lock:
                        successes += 1
                        total_bytes += result["bytes"]
                        if id_stream is not None:
                            id_stream.write(result["request_id"]+"\n")
                        # Bounded reservoir by deterministic stride. Retain raw rows
                        # only for the first 100k requests to cap client memory.
                        if len(samples) < 100000:
                            samples.append(result)
                except Exception as exc:
                    with lock:
                        errors += 1
                        if errors <= 8:
                            event("client_error", error=str(exc))
                            error_examples.append(str(exc))
        finally:
            if udp_conn is not None:
                udp_conn.close()
        return local_samples, local_hist, local_seconds
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            worker_results = list(pool.map(lambda _: worker(), range(args.concurrency)))
    finally:
        if id_stream is not None:
            id_stream.close()
    duration = time.monotonic()-started
    merged_hist = {name: {} for name in HIST_METRICS}
    second_counts = {}
    for _, local_hist, local_seconds in worker_results:
        for name, buckets in local_hist.items():
            target = merged_hist[name]
            for bucket, count in buckets.items():
                target[bucket] = target.get(bucket, 0)+count
        for second, count in local_seconds.items():
            second_counts[second] = second_counts.get(second, 0)+count
    histograms = {"subdivisions": HIST_SUBDIVISIONS,
                  "metrics": {name: sorted(buckets.items()) for name, buckets in merged_hist.items()}}
    histogram_counts = {name: sum(buckets.values()) for name, buckets in merged_hist.items()}
    required = ("response_ms", "total_ms") if args.workload == "udp" else HIST_METRICS
    if any(histogram_counts[name] != successes for name in required):
        raise RuntimeError(f"histogram count mismatch: {histogram_counts} successes={successes}")
    last_second = max(second_counts, default=0)
    second_successes = [second_counts.get(second, 0)
                        for second in range(max(int(duration)+1, last_second+1))]
    if sum(second_successes) != successes:
        raise RuntimeError(f"per-second count mismatch: {sum(second_successes)} != {successes}")
    event("client_result", started_at=wall_started, finished_at=time.time(), successes=successes, errors=errors, bytes=total_bytes,
          seconds=duration, mib_s=total_bytes/duration/(1024*1024), samples=samples,
          workload=args.workload, concurrency=args.concurrency, host=args.host,
          samples_truncated=successes > len(samples), histograms=histograms,
          histogram_counts=histogram_counts, second_successes=second_successes,
          error_examples=error_examples)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=["nodes", "backend", "client", "port-pairs", "after-expiry"])
    parser.add_argument("--nodes", type=int, default=1)
    parser.add_argument("--listen-backlog", type=int, default=100)
    parser.add_argument("--sites", type=int, default=1)
    parser.add_argument("--seconds", type=float, default=5)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--workload", choices=["small", "large", "stream", "udp"], default="small")
    parser.add_argument("--host", default="198.18.0.2")
    parser.add_argument("--interval", type=float, default=0.005, help="think time between short requests in seconds")
    parser.add_argument("--speed-check", choices=["degraded", "limited"])
    parser.add_argument("--port-range", type=int, nargs=2, metavar=("FIRST", "STOP"))
    parser.add_argument("--timeout", type=float, default=3)
    parser.add_argument("--extra-targets", default="")
    parser.add_argument("--id-stream", default="")
    parser.add_argument("--reuse-udp", action="store_true")
    args = parser.parse_args()
    for host in filter(None, args.extra_targets.split(",")):
        try:
            ipaddress.ip_address(host)
        except ValueError as exc:
            parser.error(f"invalid extra target: {host}")
        TARGETS.add(host)
    if not 1 <= args.sites <= 45000 or (args.sites > 1 and
            (args.role != "client" or not args.port_range or args.workload == "udp")):
        parser.error("--sites requires 1..45000, and TCP client with --port-range for multiple sites")
    if args.role in ("port-pairs", "after-expiry"):
        port_pairs(args.host, args.role == "after-expiry")
    elif args.role == "client":
        load(args)
    else:
        asyncio.run(serve(args))


if __name__ == "__main__":
    main()
