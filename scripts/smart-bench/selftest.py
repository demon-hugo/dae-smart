#!/usr/bin/env python3
"""Loopback-only protocol tests. No root, routing or namespace changes."""
import asyncio
import socket
import struct
import synthetic as bench


async def test():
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


if __name__ == "__main__":
    asyncio.run(test())
