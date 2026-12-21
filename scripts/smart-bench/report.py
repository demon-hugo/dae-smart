#!/usr/bin/env python3
"""Collect dae-only CPU/RSS and summarize reproducible raw benchmark artifacts."""
import collections
import csv
import json
import os
from pathlib import Path
import re
import signal
import statistics
import sys
import time


def rows(path):
    with Path(path).open() as stream:
        for line in stream:
            try:
                yield json.loads(line)
            except ValueError:
                continue


def sample(pid, destination, cgroup):
    running = True

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGTERM, stop)
    page_kib = os.sysconf("SC_PAGE_SIZE")/1024
    points = []
    while True:
        try:
            stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            cpu = int(next(line.split()[1] for line in Path(cgroup, "cpu.stat").read_text().splitlines()
                           if line.startswith("usage_usec ")))
            points.append({"at": time.monotonic(), "cgroup_cpu_us": cpu,
                           "rss_kib": int(stat[21])*page_kib})
        except (OSError, ValueError, StopIteration):
            break
        if not running:
            break
        time.sleep(.1)
    Path(destination).write_text(json.dumps(points))


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered)-1, int((len(ordered)-1)*p))]


def case(directory):
    directory = Path(directory)
    client = next(row for row in rows(directory/"client.jsonl") if row.get("kind") == "client_result")
    points = json.loads((directory/"process.json").read_text())
    cpu_s = (points[-1]["cgroup_cpu_us"]-points[0]["cgroup_cpu_us"])/1e6 if len(points)>1 else None
    seconds = points[-1]["at"]-points[0]["at"] if len(points)>1 else 0
    result = {key: client[key] for key in ("successes", "errors", "bytes", "seconds", "mib_s",
                                             "workload", "concurrency", "host", "samples_truncated")}
    result.update(case=directory.name, cpu_s=cpu_s,
                  cpu_core_pct=cpu_s/seconds*100 if seconds else None,
                  cpu_us_per_success=cpu_s/client["successes"]*1e6 if client["successes"] and cpu_s is not None else None,
                  rss_peak_kib=max((row["rss_kib"] for row in points), default=None))
    for row in client["samples"]:
        tcp = row["connect_ms"] is not None
        row["post_connect_ms"] = row["response_ms"] - row["connect_ms"] if tcp else None
        row["transfer_ms"] = row["total_ms"] - row["response_ms"] if tcp else None
    for key in ("connect_ms", "post_connect_ms", "transfer_ms", "response_ms", "total_ms"):
        values = [row[key] for row in client["samples"] if row[key] is not None]
        for name, p in (("p50", .5), ("p95", .95), ("p99", .99)):
            result[key+"_"+name] = percentile(values, p)
    ids = collections.Counter()
    node_requests = 0
    node_ids = set()
    site_file = directory.parent/"sites.txt"
    sites = int(site_file.read_text()) if site_file.exists() else 1
    exits = collections.defaultdict(set)
    for row in rows(directory.parent/"backend.jsonl"):
        if client["started_at"] <= row.get("time", 0) <= client["finished_at"] and row.get("request_id"):
            ids[row["request_id"]] += 1
    for row in rows(directory.parent/"nodes.jsonl"):
        if client["started_at"] <= row.get("time", 0) <= client["finished_at"]:
            node_requests += row.get("kind") in ("node_tcp", "node_udp")
            if row.get("kind") in ("node_request", "node_udp") and row.get("request_id"):
                node_ids.add(row["request_id"])
                if sites > 1 and row.get("kind") == "node_request":
                    site, sep, _ = row["request_id"].partition("-")
                    if sep and site.isdecimal() and int(site) < sites:
                        exits[site].add(row["node"])
    result["duplicate_backend_deliveries"] = sum(max(0, n-1) for n in ids.values())
    result["node_requests"] = node_requests
    result["backend_requests_without_proxy_evidence"] = len(set(ids)-node_ids)
    result["backend_deliveries"] = len(ids)
    result["passed"] = len(ids) == client["successes"] and len(points) >= 2 and client["successes"] > 0 and client["errors"] == 0 and node_requests > 0 and not result["duplicate_backend_deliveries"] and not result["backend_requests_without_proxy_evidence"]
    if sites > 1:
        result["observed_sites"] = len(exits)
        result["sites_with_multiple_exits"] = sum(len(nodes) > 1 for nodes in exits.values())
        result["passed"] &= len(exits) == min(sites, client["successes"])
    (directory/"result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result), flush=True)
    if not result["passed"]:
        raise SystemExit("case failed: retain logs and investigate before comparison")


def learning(directory, workload):
    # Expose counts only. Do not export keys, hashes, or local learning data.
    path, = (directory / "state" / "smart").glob("*.json")
    state = json.loads(path.read_text())["Data"]
    counts = {"sites": len(state["Sites"]), "speed_keys": len(state.get("Speeds", {})),
              "real_samples": sum(a["Count"] for n in state["Nodes"].values() for a in n["Real"])}
    (directory / "learning.json").write_text(json.dumps(counts))
    if not counts["real_samples"] or (workload in ("large", "stream") and not counts["speed_keys"]):
        raise SystemExit(f"missing observed sample: {counts}")


def handshakes(directory):
    """Correlate only synthetic client TCP flows, grouped by source port and ISN."""
    capture = (directory/"listener.capture").read_text()
    if not re.search(r"^0 packets dropped by kernel$", capture, re.M):
        raise SystemExit("incomplete listener trace, cannot classify handshakes")
    pending = collections.defaultdict(dict)
    acked = set()
    syn = re.compile(r" In +IP6? [^ ]+\.(\d+) > [^ ]+\.8080: Flags \[S\], seq (\d+)")
    reply = re.compile(r" Out +IP6? [^ ]+\.8080 > [^ ]+\.(\d+): Flags \[S\.\], seq \d+, ack (\d+)")
    with (directory/"listener.flags").open() as stream:
        for line in stream:
            match = syn.search(line)
            if match:
                port, seq = map(int, match.groups())
                pending[port][seq] = pending[port].get(seq, 0) + 1
            elif match := reply.search(line):
                port, ack = map(int, match.groups())
                acked.add((port, (ack - 1) % (1 << 32)))
    if not pending:
        raise SystemExit("no client SYN captured")
    tw = {int(line.split()[3].rsplit(":", 1)[1]) for line in
          (directory/"listener.tw").read_text().splitlines() if "timewait" in line}
    pairs = directory/"pairs.jsonl"
    details = {}
    if pairs.exists():
        events = list(rows(pairs))
        phases = ["initial", "reuse", "fresh"]
        if (directory/"remaining.tw").exists():
            phases.append("after_expiry")
        for phase in phases:
            results = [e["result"] for e in events if e["phase"] == phase]
            if len(results) != 4:
                raise SystemExit("incomplete port-pair controls")
            details[phase] = collections.Counter(results)
        failed = [e["port"] for e in events if e["result"] == "connect_timeout"]
    else:
        failed = []
        for path in ("warmup.jsonl", "client.jsonl"):
            for e in rows(directory/path):
                if e.get("kind") == "client_error" and e["error"].startswith("TCP connect timeout"):
                    failed.append(int(e["error"].split("source_port=")[1]))
    # One aggregate per port. Avoid claiming every failed request maps to the
    # last SYN when the same port timed out more than once.
    unanswered = []
    for port in sorted(set(failed)):
        attempts = pending.get(port, {})
        missing = [n for seq, n in attempts.items() if (port, seq) not in acked]
        unanswered.append(dict(port=port, distinct_syn=len(attempts),
                               unanswered_syn_counts=missing, time_wait=port in tw))
    result = dict(controls=details, logged_connect_timeouts=len(failed),
                  ports=len(pending), repeated_ports=sum(len(v)>1 for v in pending.values()),
                  timeout_ports=unanswered)
    (directory/"handshakes.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result))
    if pairs.exists() and failed:
        raise SystemExit("source-port reuse test recorded TCP connect timeouts")


def summary(directory):
    directory = Path(directory)
    records = [json.loads(path.read_text()) for path in sorted(directory.glob("*/result.json"))]
    if not records:
        raise SystemExit("no results")
    with (directory/"results.csv").open("w") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    grouped = collections.defaultdict(list)
    for row in records:
        key = re.sub(r"-r\d+$", "", row["case"])
        grouped[key].append(row)
    medians = {}
    metrics = ["cpu_us_per_success", "cpu_core_pct", "rss_peak_kib", "mib_s",
               "connect_ms_p50", "connect_ms_p95", "connect_ms_p99",
               "response_ms_p50", "response_ms_p95", "response_ms_p99",
               "post_connect_ms_p50", "post_connect_ms_p95", "post_connect_ms_p99",
               "transfer_ms_p50", "transfer_ms_p95", "transfer_ms_p99"]
    for key, group in grouped.items():
        medians[key] = {}
        for metric in metrics:
            values = [r[metric] for r in group if r[metric] is not None]
            medians[key][metric] = {"median": statistics.median(values), "min": min(values),
                                    "max": max(values)} if values else None
    comparisons = {}
    for key, values in medians.items():
        if not key.startswith("candidate-"):
            continue
        baseline = re.sub(r"^candidate-(old|smart)-", "baseline-", key)
        if baseline not in medians:
            continue
        comparisons[key] = {}
        for metric in metrics:
            current, original = values[metric], medians[baseline][metric]
            if current and original:
                diff = current["median"]-original["median"]
                comparisons[key][metric] = {"absolute_delta": diff,
                    "relative_pct": diff/original["median"]*100 if original["median"] else None}
    (directory/"summary.json").write_text(json.dumps({"groups": medians, "comparisons": comparisons}, indent=2))


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "sample":
        sample(int(sys.argv[2]), sys.argv[3], sys.argv[4])
    elif action == "handshakes":
        handshakes(Path(sys.argv[2]))
    elif action == "case":
        case(sys.argv[2])
    elif action == "learning":
        learning(Path(sys.argv[2]), sys.argv[3])
    elif action == "summary":
        summary(sys.argv[2])
