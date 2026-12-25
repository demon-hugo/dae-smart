#!/usr/bin/env python3
"""Loopback-only protocol and acceptance-tool tests. No root or namespaces."""
import asyncio
import contextlib
import io
import itertools
import json
import socket
import struct
import tempfile
from pathlib import Path
from unittest.mock import patch

import outage
import report
import synthetic as bench


async def test_protocol():
    for host, expected in (("bench6-8191.test", "fd00:201::2"),
                           ("bench4-0.test", "198.18.0.2"),
                           ("bench4-0.test.example", "bench4-0.test.example")):
        reader = asyncio.StreamReader()
        reader.feed_data(bytes([len(host)]) + host.encode() + struct.pack("!H", 8080))
        target, port = await bench.read_addr(reader, 3)
        assert target == expected and port == 8080
        assert bench.allowed(target, port) == (target in ("198.18.0.2", "fd00:201::2"))
    bench.TARGETS.add("127.0.0.1")
    backend = await asyncio.start_server(bench.http, "127.0.0.1", 0)
    port = backend.sockets[0].getsockname()[1]
    bench.BACKEND_PORTS.add(port)
    node = await asyncio.start_server(lambda r, w: bench.socks(r, w, 0), "127.0.0.1", 0)
    reader, writer = await asyncio.open_connection("127.0.0.1", node.sockets[0].getsockname()[1])
    writer.write(b"\5\1\0")
    await writer.drain()
    assert await reader.readexactly(2) == b"\5\0"
    writer.write(b"\5\1\0" + bench.pack_addr("127.0.0.1", port))
    await writer.drain()
    assert (await reader.readexactly(10))[:2] == b"\5\0"
    writer.write(b"GET /small HTTP/1.1\r\nHost: bench.test\r\n\r\n")
    await writer.drain()
    response = await reader.read()
    header, body = response.split(b"\r\n\r\n")
    assert b"200 OK" in header and len(body) == 256
    writer.close()
    backend.close()
    node.close()
    await backend.wait_closed()
    await node.wait_closed()

    loop = asyncio.get_running_loop()
    backend_udp, _ = await loop.create_datagram_endpoint(bench.BackendUDP,
                                                        local_addr=("127.0.0.1", 0))
    udp_port = backend_udp.get_extra_info("sockname")[1]
    bench.BACKEND_PORTS.add(udp_port)
    relay, _ = await loop.create_datagram_endpoint(lambda: bench.RelayUDP(0),
                                                   local_addr=("127.0.0.1", 0))
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
            client.setblocking(False)
            frame = b"\0\0\0" + bench.pack_addr("127.0.0.1", udp_port) + b"echo"
            await loop.sock_sendto(client, frame, relay.get_extra_info("sockname"))
            response, _ = await asyncio.wait_for(loop.sock_recvfrom(client, 2048), 2)
            assert response.endswith(b"echo")
    finally:
        relay.close()
        backend_udp.close()
    print("SOCKS5 TCP and UDP loopback tests passed")


def _case_fixture(root, client=None, backend=None, nodes=None, stream=None):
    folder = root/"candidate-smart-n12-c1-v4-small-r1"
    folder.mkdir(parents=True)
    (root/"backend.jsonl").write_text("".join(json.dumps(row)+"\n" for row in (
        backend if backend is not None else
        [{"time": 1.5, "kind": "backend_tcp", "request_id": "A"}])))
    (root/"nodes.jsonl").write_text("".join(json.dumps(row)+"\n" for row in (
        nodes if nodes is not None else
        [{"time": 1.4, "kind": "node_tcp"},
         {"time": 1.4, "kind": "node_request", "request_id": "A", "node": 0}])))
    sample = {"request_id": "A", "connect_ms": 1, "response_ms": 2, "total_ms": 3, "bytes": 256}
    result = client if client is not None else {
        "kind": "client_result", "workload": "small", "concurrency": 1, "host": "198.18.0.2",
        "successes": 1, "errors": 0, "bytes": 256, "seconds": 1, "mib_s": 256/1048576,
        "started_at": 1, "finished_at": 2, "samples_truncated": False, "samples": [sample]}
    (folder/"client.jsonl").write_text(json.dumps(result)+"\n")
    if stream is not None:
        (folder/"client-ids.txt").write_text("".join(line+"\n" for line in stream))
    (folder/"process.json").write_text(json.dumps([
        {"at": 1, "cgroup_cpu_us": 100, "rss_kib": 123},
        {"at": 2, "cgroup_cpu_us": 200, "rss_kib": 123}]))
    return folder


def _accepts(folder):
    with contextlib.redirect_stdout(io.StringIO()):
        try:
            report.case(folder)
            return True
        except SystemExit as exc:
            if exc.code:
                return False
            raise


def test_report_tool():
    sample = {"request_id": "A", "connect_ms": 1, "response_ms": 2, "total_ms": 3, "bytes": 256}
    def client(**updates):
        value = {
            "kind": "client_result", "workload": "small", "concurrency": 1, "host": "198.18.0.2",
            "successes": 1, "errors": 0, "bytes": 256, "seconds": 1, "mib_s": 256/1048576,
            "started_at": 1, "finished_at": 2, "samples_truncated": False, "samples": [sample]}
        value.update(updates)
        return value

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        good = _case_fixture(base/"good")
        assert _accepts(good)
        health = _case_fixture(base/"health-probe-ok", nodes=[
            {"time": 1.4, "kind": "node_tcp"},
            {"time": 1.4, "kind": "node_request", "request_id": "A", "node": 0},
            {"time": 1.6, "kind": "node_udp", "port": 53, "request_id": "health", "node": 0}])
        assert _accepts(health)
        truncated = _case_fixture(
            base/"truncated-ok", client=client(successes=1, samples=[], samples_truncated=True),
            stream=["A"])
        assert _accepts(truncated)
        cases = {
            "backend-id-mismatch": dict(backend=[{"time": 1.5, "kind": "backend_tcp", "request_id": "B"}]),
            "proxy-id-mismatch": dict(nodes=[
                {"time": 1.4, "kind": "node_tcp"},
                {"time": 1.4, "kind": "node_request", "request_id": "B", "node": 0}]),
            "duplicate-backend": dict(backend=[
                {"time": 1.5, "kind": "backend_tcp", "request_id": "A"},
                {"time": 1.5, "kind": "backend_tcp", "request_id": "A"}]),
            "missing-backend": dict(backend=[]),
            "extra-backend": dict(backend=[
                {"time": 1.5, "kind": "backend_tcp", "request_id": "A"},
                {"time": 1.5, "kind": "backend_tcp", "request_id": "C"}]),
            "tunnel-only": dict(nodes=[{"time": 1.4, "kind": "node_tcp"}]),
            "late-backend": dict(backend=[
                {"time": 1.5, "kind": "backend_tcp", "request_id": "A"},
                {"time": 3.5, "kind": "backend_tcp", "request_id": "A"}]),
            "late-proxy": dict(nodes=[
                {"time": 1.4, "kind": "node_tcp"},
                {"time": 1.4, "kind": "node_request", "request_id": "A", "node": 0},
                {"time": 3.4, "kind": "node_request", "request_id": "A", "node": 0}]),
            "wrong-content-length": dict(client=client(samples=[dict(sample, bytes=128)])),
            "missing-client-id": dict(client=client(samples=[{k: v for k, v in sample.items() if k != "request_id"}])),
            "duplicate-client-id": dict(client=client(successes=2, samples=[sample, sample])),
            "proxy-error": dict(client=client(errors=1)),
            "truncated-without-stream": dict(client=client(samples=[], samples_truncated=True)),
        }
        for name, kwargs in cases.items():
            folder = _case_fixture(base/name, **kwargs)
            if name == "duplicate-client-id":
                (base/name/"backend.jsonl").write_text(
                    (base/name/"backend.jsonl").read_text() +
                    json.dumps({"time": 1.5, "kind": "backend_tcp", "request_id": "A"})+"\n")
                (base/name/"nodes.jsonl").write_text(
                    (base/name/"nodes.jsonl").read_text() +
                    json.dumps({"time": 1.4, "kind": "node_request", "request_id": "A", "node": 0})+"\n")
            assert not _accepts(folder), name
        for name, filename in (("bad-backend-line", "backend.jsonl"),
                               ("bad-proxy-line", "nodes.jsonl")):
            folder = _case_fixture(base/name)
            with (base/name/filename).open("a") as stream:
                stream.write("not-json\n")
            assert not _accepts(folder), name
        folder = _case_fixture(base/"truncated-stream-mismatch", client=client(
            successes=2, errors=0, samples=[], samples_truncated=True), stream=["A"])
        (base/"truncated-stream-mismatch"/"backend.jsonl").write_text(
            (base/"truncated-stream-mismatch"/"backend.jsonl").read_text() +
            json.dumps({"time": 1.5, "kind": "backend_tcp", "request_id": "C"})+"\n")
        assert not _accepts(folder)

        # Full-run histograms must cover every success and are used for
        # quantiles instead of the capped raw sample reservoir.
        pairs = [[bench.histogram_bucket(value), 1] for value in (2 * 1000, 100 * 1000)]
        hist = {"subdivisions": bench.HIST_SUBDIVISIONS,
                "metrics": {name: pairs for name in report.HIST_METRICS}}
        sample_a = dict(sample, request_id="A")
        sample_b = dict(sample, request_id="B")
        hist_client = client(successes=2, bytes=512,
                             samples=[sample_a, sample_b],
                             histograms=hist, histogram_counts={
                                 name: 2 for name in report.HIST_METRICS},
                             second_successes=[2])
        folder = _case_fixture(
            base/"histogram-ok", client=hist_client,
            backend=[{"time": 1.5, "kind": "backend_tcp", "request_id": "A"},
                     {"time": 1.5, "kind": "backend_tcp", "request_id": "B"}],
            nodes=[{"time": 1.4, "kind": "node_tcp"},
                   {"time": 1.4, "kind": "node_request", "request_id": "A", "node": 0},
                   {"time": 1.4, "kind": "node_request", "request_id": "B", "node": 0}])
        assert _accepts(folder)
        saved = json.loads((folder/"result.json").read_text())
        assert saved["response_ms_p95"] == report.histogram_bucket_ms(pairs[0][0])
        bad_hist = dict(hist_client, histograms={"subdivisions": bench.HIST_SUBDIVISIONS,
                                                 "metrics": dict(hist["metrics"],
                                                                 response_ms=pairs[:1])})
        folder = _case_fixture(
            base/"histogram-count-mismatch", client=bad_hist,
            backend=[{"time": 1.5, "kind": "backend_tcp", "request_id": "A"},
                     {"time": 1.5, "kind": "backend_tcp", "request_id": "B"}],
            nodes=[{"time": 1.4, "kind": "node_tcp"},
                   {"time": 1.4, "kind": "node_request", "request_id": "A", "node": 0},
                   {"time": 1.4, "kind": "node_request", "request_id": "B", "node": 0}])
        assert not _accepts(folder)
        folder = _case_fixture(
            base/"histogram-second-mismatch", client=dict(hist_client, second_successes=[100]),
            backend=[{"time": 1.5, "kind": "backend_tcp", "request_id": "A"},
                     {"time": 1.5, "kind": "backend_tcp", "request_id": "B"}],
            nodes=[{"time": 1.4, "kind": "node_tcp"},
                   {"time": 1.4, "kind": "node_request", "request_id": "A", "node": 0},
                   {"time": 1.4, "kind": "node_request", "request_id": "B", "node": 0}])
        assert not _accepts(folder)
    print("report case fixtures passed")


def test_summary_manifest():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        variants = ["baseline", "candidate-old", "candidate-smart"]
        orders = [list(p) for p in itertools.permutations(variants)]
        cases = []
        for round_no in range(1, 7):
            for position, variant in enumerate(orders[round_no-1]):
                case = f"{variant}-n1-c1-v4-small-r{round_no}"
                folder = root/case
                folder.mkdir()
                (folder/"result.json").write_text(json.dumps({
                    "case": case, "passed": True, "failures": [],
                    "cpu_us_per_success": 100.0, "mib_s": 10.0}))
                cases.append({"case": case, "run_id": case, "nodes": 1, "concurrency": 1,
                              "family": 4, "workload": "small", "round": round_no,
                              "variant": variant, "position": position, "order": orders[round_no-1]})
        manifest = {"schema": 1, "parameters": {
            "nodes": [1], "concurrencies": [1], "families": [4], "workloads": ["small"],
            "rounds": 6, "variants": variants, "warmup": 1, "seconds": 1},
            "orders": orders, "cases": cases}
        (root/"manifest.json").write_text(json.dumps(manifest))
        report.summary(root)
        summary = json.loads((root/"summary.json").read_text())
        assert summary["passed"] and summary["expected_cases"] == 18
        assert not summary["failures"]

        (root/cases[0]["case"]/"result.json").unlink()
        try:
            report.summary(root)
        except SystemExit as exc:
            assert exc.code
        else:
            raise AssertionError("missing result was accepted")
        summary = json.loads((root/"summary.json").read_text())
        assert not summary["passed"] and summary["failures"]

        (root/cases[0]["case"]/"result.json").write_text(json.dumps({
            "case": cases[0]["case"], "passed": True, "failures": []}))
        bad_manifest = dict(manifest, orders=[orders[0]]*6)
        (root/"manifest.json").write_text(json.dumps(bad_manifest))
        try:
            report.summary(root)
        except SystemExit as exc:
            assert exc.code
        else:
            raise AssertionError("unbalanced order schedule was accepted")
    print("summary manifest checks passed")


def test_outage_contract():
    def freeze(bucket, kind, total, idle=0, active=0):
        flags = {"frozen_"+bucket: 1, "frozen_active_"+bucket: 1} if kind == "active" else \
                {"frozen_idle_"+bucket: 1} if kind == "idle" else {}
        return dict(flags, **{
            "frozen_ms_"+bucket: total,
            "frozen_idle_ms_"+bucket: idle,
            "frozen_active_ms_"+bucket: active,
        })

    def state(tcp_active, tcp_recovered, udp_kind, recoveries, **extra):
        value = {}
        for bucket in ("tcp4", "tcp6"):
            if tcp_active:
                value.update(freeze(bucket, "active", 3000, active=3000))
            elif tcp_recovered:
                value.update(freeze(bucket, "recovered", 7000, active=7000))
        for bucket in ("udp4", "udp6"):
            if udp_kind == "idle":
                value.update(freeze(bucket, "idle", 1000, idle=1000))
            elif udp_kind == "idle-later":
                value.update(freeze(bucket, "idle", 7000, idle=7000))
            elif udp_kind == "active":
                value.update(freeze(bucket, "active", 8000, idle=7000, active=1000))
            elif udp_kind == "recovered":
                value.update(freeze(bucket, "recovered", 9000, idle=7000, active=2000))
        value["recoveries"] = recoveries
        value.update(extra)
        return value

    states = [
        state(True, False, "idle", 0, silent_samples=40),
        state(True, False, "idle", 0, frozen_samples=40),
        state(False, True, "idle-later", 2, frozen_samples=40),
        state(False, True, "active", 2, frozen_samples=42),
        state(False, True, "recovered", 4, frozen_samples=42),
    ]
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        def request(family, site, rid, delayed):
            node = site % 12
            with (root/"nodes.jsonl").open("a") as out:
                out.write(json.dumps({"time": 1, "kind": "node_request", "node": node, "request_id": rid})+"\n")
            with (root/"backend.jsonl").open("a") as out:
                out.write(json.dumps({"time": 1, "kind": "backend_tcp", "request_id": rid})+"\n")
        def udp_request(family, host, rid):
            logged = (rid.encode() + b"x"*992)[:64].hex()
            node = 0 if host.endswith(".2") or host.endswith("::2") else 1
            with (root/"nodes.jsonl").open("a") as out:
                out.write(json.dumps({"time": 1, "kind": "node_udp", "node": node, "port": 9000, "request_id": logged})+"\n")
            with (root/"backend.jsonl").open("a") as out:
                out.write(json.dumps({"time": 1, "kind": "backend_udp", "request_id": logged})+"\n")
            return logged
        output = io.StringIO()
        with patch.object(outage, "request", request), \
                patch.object(outage, "udp_request", udp_request), \
                patch.object(outage.time, "sleep"), \
                patch.object(outage.subprocess, "check_output",
                             side_effect=[json.dumps(row) for row in states]), \
                contextlib.redirect_stdout(output):
            outage.run(root, "mock")
        result = json.loads(output.getvalue())
        assert result["deliveries"] == 44 and result["udp_deliveries"] == 4
        assert result["recoveries"] == 4 and result["tcp_recoveries"] == 2
        assert result["shared_exits"] == 20
        bad = dict(states[4], frozen_idle_udp4=1)
        try:
            outage.validate_freeze(
                bad, recovered=("tcp4", "tcp6", "udp4", "udp6"))
        except RuntimeError:
            pass
        else:
            raise AssertionError("overlapping active/idle freeze accepted")
        bad = dict(states[4], frozen_active_ms_udp4=1)
        try:
            outage.validate_freeze(
                bad, recovered=("tcp4", "tcp6", "udp4", "udp6"))
        except RuntimeError:
            pass
        else:
            raise AssertionError("non-conserved freeze time accepted")
    print("outage staged fixture passed")


if __name__ == "__main__":
    asyncio.run(test_protocol())
    test_report_tool()
    test_outage_contract()
    test_summary_manifest()
