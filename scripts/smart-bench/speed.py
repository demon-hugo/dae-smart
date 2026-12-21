#!/usr/bin/env python3
"""Verify Smart's download trial using nine independent application requests."""
import json
from pathlib import Path
import sys

from report import rows
from synthetic import request


def check(root, host, mode):
    samples = [request(host, "large", 4, 24000+i) for i in range(9)]
    seen = [r for r in rows(root/"nodes.jsonl") if r.get("kind") == "node_request"]
    delivered = [r["request_id"] for r in rows(root/"backend.jsonl")
                 if r.get("kind") == "backend_tcp" and r.get("request_id")]
    if len(delivered) != 9 or len(set(delivered)) != 9 or delivered != [r["request_id"] for r in seen]:
        raise RuntimeError("unexpected proxy or backend delivery")
    nodes = [r["node"] for r in seen]
    elapsed = [round(r["total_ms"]-r["response_ms"], 1) for r in samples]
    print(json.dumps(dict(mode=mode, nodes=nodes, transfer_ms=elapsed, deliveries=len(delivered))))
    if (len(set(nodes[:6])) != 1 or nodes[6] == nodes[0] or nodes[7] != nodes[6]
            or nodes[8] != (nodes[6] if mode == "degraded" else nodes[0])):
        raise RuntimeError("unexpected exit before or after the validation trial")
    fast = range(3) if mode == "limited" else (0, 1, 2, 6, 7, 8)
    if any((ms < 400) != (i in fast) for i, ms in enumerate(elapsed)):
        raise RuntimeError("download delay injection not observed")


if __name__ == "__main__":
    check(Path(sys.argv[1]), sys.argv[2], sys.argv[3])
