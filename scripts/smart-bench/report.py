#!/usr/bin/env python3
"""Collect dae-only CPU/RSS and summarize reproducible raw benchmark artifacts."""
import collections
from collections import Counter
import csv
import itertools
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


HIST_METRICS = ("connect_ms", "post_connect_ms", "transfer_ms", "response_ms", "total_ms")
HIST_SUBDIVISIONS = 32


def histogram_bucket_ms(bucket):
    if bucket <= 0:
        return 0.0
    exponent, sub = divmod(bucket-1, HIST_SUBDIVISIONS)
    low = (1 << exponent)*(HIST_SUBDIVISIONS+sub)/HIST_SUBDIVISIONS
    high = (1 << exponent)*(HIST_SUBDIVISIONS+sub+1)/HIST_SUBDIVISIONS
    return (low+high)/2/1000.0


def histogram_quantile(pairs, p):
    total = sum(count for _, count in pairs)
    if total == 0:
        return None
    target = min(total, int((total-1)*p)+1)
    cumulative = 0
    for bucket, count in sorted(pairs):
        cumulative += count
        if cumulative >= target:
            return histogram_bucket_ms(bucket)
    return None


def strict_row_iter(path, failures, label):
    try:
        stream = Path(path).open()
    except OSError as exc:
        failures.append(f"missing {label} log: {exc}")
        return
    with stream:
        for number, line in enumerate(stream, 1):
            if not line.strip():
                failures.append(f"empty {label} log line {number}")
                continue
            try:
                row = json.loads(line)
            except ValueError as exc:
                failures.append(f"malformed {label} log line {number}: {exc}")
                continue
            if not isinstance(row, dict):
                failures.append(f"non-object {label} log line {number}")
                continue
            yield row


def strict_rows(path, failures, label):
    return list(strict_row_iter(path, failures, label))


def case(directory):
    directory = Path(directory)
    failures = []
    client_rows = strict_rows(directory/"client.jsonl", failures, "client")
    clients = [row for row in client_rows if row.get("kind") == "client_result"]
    if len(clients) != 1:
        failures.append(f"expected one client_result, got {len(clients)}")
    if not clients:
        result = {"case": directory.name, "passed": False, "failures": failures}
        (directory/"result.json").write_text(json.dumps(result, indent=2))
        print(json.dumps(result), flush=True)
        raise SystemExit("case failed: missing client_result")
    client = clients[0]
    try:
        points = json.loads((directory/"process.json").read_text())
    except (OSError, ValueError) as exc:
        failures.append(f"invalid process samples: {exc}")
        points = []
    if not isinstance(points, list):
        failures.append("process samples are not a list")
        points = []
    cpu_s = (points[-1]["cgroup_cpu_us"]-points[0]["cgroup_cpu_us"])/1e6 if len(points)>1 else None
    seconds = points[-1]["at"]-points[0]["at"] if len(points)>1 else 0
    result = {key: client.get(key) for key in ("successes", "errors", "bytes", "seconds", "mib_s",
                                               "workload", "concurrency", "host", "samples_truncated")}
    result.update(case=directory.name, cpu_s=cpu_s,
                  cpu_core_pct=cpu_s/seconds*100 if seconds else None,
                  cpu_us_per_success=cpu_s/client.get("successes")*1e6 if client.get("successes") and cpu_s is not None else None,
                  rss_peak_kib=max((row.get("rss_kib") for row in points if isinstance(row, dict)), default=None))
    samples = client.get("samples")
    if not isinstance(samples, list):
        failures.append("client samples missing")
        samples = []
    for row in samples:
        if not isinstance(row, dict):
            failures.append("non-object client sample")
            continue
        tcp = row.get("connect_ms") is not None
        try:
            row["post_connect_ms"] = row["response_ms"] - row["connect_ms"] if tcp else None
            row["transfer_ms"] = row["total_ms"] - row["response_ms"] if tcp else None
        except (KeyError, TypeError):
            failures.append("malformed client sample latency fields")
            row["post_connect_ms"] = row["transfer_ms"] = None
    for key in ("connect_ms", "post_connect_ms", "transfer_ms", "response_ms", "total_ms"):
        values = [row[key] for row in samples if isinstance(row, dict) and row.get(key) is not None]
        for name, p in (("p50", .5), ("p95", .95), ("p99", .99)):
            result[key+"_"+name] = percentile(values, p)

    if "histograms" in client:
        histograms = client.get("histograms")
        counts_meta = client.get("histogram_counts")
        if counts_meta is not None and not isinstance(counts_meta, dict):
            failures.append("invalid histogram_counts")
            counts_meta = None
        if not isinstance(histograms, dict) or histograms.get("subdivisions") != HIST_SUBDIVISIONS:
            failures.append("invalid histogram metadata")
        elif not isinstance(histograms.get("metrics"), dict):
            failures.append("missing histogram metrics")
        else:
            required = ("response_ms", "total_ms") if client.get("workload") == "udp" else HIST_METRICS
            for name in HIST_METRICS:
                raw = histograms["metrics"].get(name, [])
                pairs = []
                valid = isinstance(raw, list)
                if valid:
                    for item in raw:
                        if (not isinstance(item, list) or len(item) != 2 or
                                not isinstance(item[0], int) or not isinstance(item[1], int) or
                                item[0] < 0 or item[1] <= 0):
                            valid = False
                            break
                        pairs.append((item[0], item[1]))
                if not valid:
                    failures.append(f"invalid histogram for {name}")
                    continue
                total = sum(count for _, count in pairs)
                expected = client.get("successes") if name in required else 0
                if total != expected:
                    failures.append(f"histogram {name} count {total} != {expected}")
                if counts_meta is not None and counts_meta.get(name, 0) != total:
                    failures.append(f"histogram_counts {name} mismatch")
                if name in required and total == expected:
                    for suffix, q in (("p50", .5), ("p95", .95), ("p99", .99)):
                        result[name+"_"+suffix] = histogram_quantile(pairs, q)
        second_successes = client.get("second_successes")
        if (not isinstance(second_successes, list) or
                any(not isinstance(count, int) or count < 0 for count in second_successes) or
                sum(second_successes) != client.get("successes")):
            failures.append("per-second histogram coverage mismatch")

    expected_body = {"small": 256, "large": 2 << 20, "stream": 32 << 20, "udp": 1024}.get(client.get("workload"))
    for index, row in enumerate(samples):
        if not isinstance(row, dict):
            continue
        rid = row.get("request_id")
        if not isinstance(rid, str) or not rid or any(ch.isspace() for ch in rid):
            failures.append(f"client sample {index} missing valid request_id")
        if expected_body is not None and row.get("bytes") != expected_body:
            failures.append(f"client sample {index} content length {row.get('bytes')} != {expected_body}")
        tcp = row.get("connect_ms") is not None
        if not isinstance(row.get("response_ms"), (int, float)) or not isinstance(row.get("total_ms"), (int, float)):
            failures.append(f"client sample {index} missing timing")
        elif tcp and not isinstance(row.get("connect_ms"), (int, float)):
            failures.append(f"client sample {index} invalid connect timing")
    stream_path = directory/"client-ids.txt"
    client_counter = Counter()
    client_id_count = 0
    if stream_path.exists():
        try:
            with stream_path.open() as stream:
                for number, raw in enumerate(stream, 1):
                    line = raw.rstrip("\n")
                    if not line or line.strip() != line or any(ch.isspace() for ch in line):
                        failures.append(f"malformed client ID stream line {number}")
                        continue
                    client_counter[line] += 1
                    client_id_count += 1
        except OSError as exc:
            failures.append(f"unreadable client ID stream: {exc}")
        if not client.get("samples_truncated") and len(samples) != client_id_count:
            failures.append("client sample count differs from ID stream")
        sample_ids = [row.get("request_id") for row in samples if isinstance(row, dict)]
        if Counter(sample_ids) - client_counter:
            failures.append("client sample ID absent from ID stream")
    else:
        if client.get("samples_truncated"):
            failures.append("truncated client samples without full ID stream")
        if len(samples) != client.get("successes"):
            failures.append("client sample count differs from successes")
        sample_ids = [row.get("request_id") for row in samples if isinstance(row, dict)]
        for rid in sample_ids:
            if isinstance(rid, str) and rid:
                client_counter[rid] += 1
                client_id_count += 1
        if client_id_count != len(samples):
            failures.append("client samples missing request_id")
    if client_id_count != client.get("successes"):
        failures.append(f"client ID count {client_id_count} != successes {client.get('successes')}")
    if any(count != 1 for count in client_counter.values()):
        failures.append("duplicate client request IDs")

    site_file = directory.parent/"sites.txt"
    sites = int(site_file.read_text()) if site_file.exists() else 1
    started_at, finished_at = client.get("started_at"), client.get("finished_at")
    if not isinstance(started_at, (int, float)) or not isinstance(finished_at, (int, float)) or finished_at < started_at:
        failures.append("invalid client time window")
        started_at, finished_at = 0, 0

    def in_window(row):
        t = row.get("time")
        return isinstance(t, (int, float)) and started_at <= t <= finished_at

    proxy_counter = Counter()
    node_requests = 0
    exits = collections.defaultdict(set)
    for row in strict_row_iter(directory.parent/"nodes.jsonl", failures, "proxy"):
        window = in_window(row)
        if window and row.get("kind") in ("node_tcp", "node_udp"):
            node_requests += 1
        if row.get("kind") == "node_udp" and row.get("port") == 53:
            # UDP DNS health-check probes are not application requests.
            continue
        rid = row.get("request_id")
        if rid is None:
            if row.get("kind") in ("node_request", "node_udp"):
                failures.append("proxy application row missing request_id")
            continue
        if not isinstance(rid, str) or not rid:
            failures.append("invalid proxy request_id")
            continue
        if not isinstance(row.get("time"), (int, float)):
            failures.append("proxy application row missing time")
            continue
        if window:
            proxy_counter[rid] += 1
            if sites > 1 and row.get("kind") == "node_request":
                site, sep, _ = rid.partition("-")
                if sep and site.isdecimal() and int(site) < sites:
                    exits[site].add(row.get("node"))
        elif rid in client_counter:
            failures.append("cross-window proxy evidence")
    backend_counter = Counter()
    for row in strict_row_iter(directory.parent/"backend.jsonl", failures, "backend"):
        rid = row.get("request_id")
        if rid is None:
            continue
        if not isinstance(rid, str) or not rid:
            failures.append("invalid backend request_id")
            continue
        if not isinstance(row.get("time"), (int, float)):
            failures.append("backend application row missing time")
            continue
        if in_window(row):
            backend_counter[rid] += 1
        elif rid in client_counter:
            failures.append("cross-window backend evidence")
    if proxy_counter != client_counter:
        failures.append("proxy/client request ID multiset mismatch")
    if backend_counter != client_counter:
        failures.append("backend/client request ID multiset mismatch")

    ids = backend_counter
    result["duplicate_backend_deliveries"] = sum(max(0, n-1) for n in ids.values())
    result["node_requests"] = node_requests
    result["backend_requests_without_proxy_evidence"] = sum(
        1 for rid in backend_counter if rid not in proxy_counter)
    result["backend_deliveries"] = sum(backend_counter.values())
    result["client_deliveries"] = client_id_count
    result["proxy_application_requests"] = sum(proxy_counter.values())
    result["passed"] = (
        not failures and client_id_count == client.get("successes") and client.get("successes", 0) > 0
        and client.get("errors") == 0 and len(points) >= 2 and node_requests > 0
        and not result["duplicate_backend_deliveries"]
        and not result["backend_requests_without_proxy_evidence"]
    )
    if sites > 1:
        result["observed_sites"] = len(exits)
        result["sites_with_multiple_exits"] = sum(len(nodes) > 1 for nodes in exits.values())
        result["passed"] &= len(exits) == min(sites, client.get("successes", 0))
    result["failures"] = failures
    (directory/"result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result), flush=True)
    if not result["passed"]:
        raise SystemExit("case failed: retain logs and investigate before comparison")


def learning(directory, workload):
    # Expose counts only. Do not export keys, hashes, or local learning data.
    path, = (directory / "state" / "smart").glob("*.json")
    state = json.loads(path.read_text())["Data"]
    counts = {"sites": len(state["Sites"]), "speed_keys": len(state.get("Speeds", {})),
              "real_samples": sum(a["Count"] for n in state["Nodes"].values() for a in n["Real"]),
              "real_samples_by_bucket": []}
    for bucket in range(4):
        counts["real_samples_by_bucket"].append(
            sum(n["Real"][bucket]["Count"] for n in state["Nodes"].values()))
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
    failures = []
    expected = set()
    manifest = None
    manifest_path = directory/"manifest.json"
    if not manifest_path.exists():
        failures.append("missing manifest.json")
    else:
        try:
            manifest = json.loads(manifest_path.read_text())
        except (OSError, ValueError) as exc:
            failures.append(f"invalid manifest.json: {exc}")
    if manifest is not None:
        params = manifest.get("parameters", {})
        try:
            nodes = params["nodes"]
            concurrencies = params["concurrencies"]
            families = params["families"]
            workloads = params["workloads"]
            rounds = int(params["rounds"])
            variants = params["variants"]
            if rounds < 1 or not variants or not nodes or not concurrencies or not families or not workloads:
                raise ValueError("empty grid")
            for n in nodes:
                for c in concurrencies:
                    for family in families:
                        for workload in workloads:
                            for r in range(1, rounds+1):
                                for variant in variants:
                                    expected.add(f"{variant}-n{n}-c{c}-v{family}-{workload}-r{r}")
            manifest_cases = [row["case"] for row in manifest.get("cases", [])]
            if len(manifest_cases) != len(set(manifest_cases)):
                failures.append("duplicate cases in manifest")
            if set(manifest_cases) != expected:
                failures.append(f"manifest grid mismatch: missing {len(expected-set(manifest_cases))}, extra {len(set(manifest_cases)-expected)}")
            orders = manifest.get("orders", [])
            if len(orders) != rounds:
                failures.append("manifest order count mismatch")
            if any(sorted(order) != sorted(variants) for order in orders):
                failures.append("manifest order is not a variant permutation")
            if len(variants) == 3 and orders:
                counts = Counter(tuple(order) for order in orders)
                if rounds < 6:
                    if any(count > 1 for count in counts.values()):
                        failures.append("orders repeat before all six permutations")
                else:
                    low, high = rounds//6, (rounds+5)//6
                    if any(counts.get(tuple(p), 0) < low or counts.get(tuple(p), 0) > high
                           for p in itertools.permutations(variants)):
                        failures.append("variant order schedule is not balanced")
        except (KeyError, TypeError, ValueError) as exc:
            failures.append(f"invalid manifest parameters: {exc}")

    records = []
    observed = {}
    for path in sorted(directory.glob("*/result.json")):
        try:
            row = json.loads(path.read_text())
        except (OSError, ValueError) as exc:
            failures.append(f"invalid result {path.parent.name}: {exc}")
            continue
        case_name = row.get("case", path.parent.name)
        if case_name != path.parent.name:
            failures.append(f"case name mismatch: {case_name} vs {path.parent.name}")
        if case_name in observed:
            failures.append(f"duplicate result case: {case_name}")
        observed[case_name] = row
        if not row.get("passed"):
            failures.append(f"failed case: {case_name}")
        if row.get("failures"):
            failures.append(f"case failures: {case_name}: {row['failures'][0]}")
        records.append(row)
    if expected:
        missing = expected-set(observed)
        extra = set(observed)-expected
        if missing:
            failures.append(f"missing result cases: {len(missing)} (e.g. {sorted(missing)[0]})")
        if extra:
            failures.append(f"unexpected result cases: {len(extra)} (e.g. {sorted(extra)[0]})")
    if not records:
        failures.append("no results")
    if records:
        fieldnames = []
        for row in records:
            for key in row:
                if key not in fieldnames:
                    fieldnames.append(key)
        with (directory/"results.csv").open("w") as stream:
            writer = csv.DictWriter(stream, fieldnames=fieldnames)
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
            values = [r[metric] for r in group if r.get(metric) is not None]
            medians[key][metric] = {"median": statistics.median(values), "min": min(values),
                                    "max": max(values)} if values else None
    comparisons = {}
    manifest_variants = set((manifest or {}).get("parameters", {}).get("variants", []))
    for key, values in medians.items():
        if not key.startswith("candidate-"):
            continue
        baseline = re.sub(r"^candidate-(old|smart)-", "baseline-", key)
        if baseline not in medians:
            if "baseline" in manifest_variants:
                failures.append(f"missing baseline pair for {key}")
            continue
        comparisons[key] = {}
        for metric in metrics:
            current, original = values[metric], medians[baseline][metric]
            if current and original:
                diff = current["median"]-original["median"]
                comparisons[key][metric] = {"absolute_delta": diff,
                    "relative_pct": diff/original["median"]*100 if original["median"] else None}
    passed = not failures
    (directory/"summary.json").write_text(json.dumps(
        {"passed": passed, "failures": failures, "expected_cases": len(expected),
         "observed_cases": len(records), "groups": medians, "comparisons": comparisons}, indent=2))
    if not passed:
        raise SystemExit("summary incomplete or failed: " + "; ".join(failures[:4]))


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
