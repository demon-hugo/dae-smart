#!/usr/bin/env bash
# Isolated Linux end-to-end benchmark. Requires root, iproute2, mount, Python 3.
set -euo pipefail
# SOCKS UDP associations retain a control socket until the endpoint expires.
ulimit -Sn 65536
BASELINE= CANDIDATE= OUT= FULL=0 FAULT=0 VARIANT= TRACE_MODE=none TRACE_TCP=0 PORT_PAIRS=0 UNIQUE_PORTS=0 WAIT_TW=0 ROUTING=0 OUTAGE=0 SPEED= REUSE_UDP=0
NODE_OVERRIDE= CONCURRENCY_OVERRIDE= FAMILY_OVERRIDE= WORKLOAD_OVERRIDE=
SECONDS_PER_RUN=5 WARMUP=2 ROUNDS=1
LISTEN_BACKLOG=
SITES=1
while (($#)); do
 case "$1" in
 --baseline) BASELINE=$(realpath "$2"); shift 2 ;;
 --candidate) CANDIDATE=$(realpath "$2"); shift 2 ;;
 --out) OUT=$(realpath -m "$2"); shift 2 ;;
 --nodes) NODE_OVERRIDE=$2; shift 2 ;;
 --listen-backlog) LISTEN_BACKLOG=$2; shift 2 ;;
 --sites) SITES=$2; shift 2 ;;
 --concurrency) CONCURRENCY_OVERRIDE=$2; shift 2 ;;
 --family) FAMILY_OVERRIDE=$2; shift 2 ;;
 --workloads) WORKLOAD_OVERRIDE=$2; shift 2 ;;
 --unique-ports) UNIQUE_PORTS=1; shift ;;
 --reuse-udp) REUSE_UDP=1; shift ;;
 --wait-tw) WAIT_TW=1; PORT_PAIRS=1; TRACE_TCP=1; shift ;;
 --port-pairs) PORT_PAIRS=1; TRACE_TCP=1; shift ;;
 --trace-tcp) TRACE_TCP=1; shift ;;
 --trace-splice|--trace-syscalls)
  [[ $TRACE_MODE = none ]] || { echo "choose one trace mode" >&2; exit 2; }
  TRACE_MODE=${1#--trace-}; shift ;;
 --variant) VARIANT=$2; shift 2 ;;
 --speed-check) SPEED=$2; shift 2 ;;
 --outage) OUTAGE=1; shift ;;
 --routing) ROUTING=1; shift ;;
 --fault) FAULT=1; shift ;;
 --full) FULL=1; SECONDS_PER_RUN=120; WARMUP=30; ROUNDS=12; shift ;;
 --seconds) SECONDS_PER_RUN=$2; shift 2 ;;
 --warmup) WARMUP=$2; shift 2 ;;
 --rounds) ROUNDS=$2; shift 2 ;;
 *) echo "unknown argument $1" >&2; exit 2 ;;
 esac
done
api_config=
if [[ $SITES != 1 ]]; then
 [[ $SITES =~ ^[1-9][0-9]{0,4}$ && $SITES -le 45000 && $UNIQUE_PORTS = 1 && $FAULT = 0 ]] || { echo "--sites requires 1..45000 and --unique-ports" >&2; exit 2; }
fi
if [[ -n $LISTEN_BACKLOG ]]; then
 [[ $LISTEN_BACKLOG =~ ^[1-9][0-9]{0,3}$ && $LISTEN_BACKLOG -le 4096 && $FAULT = 0 && $OUTAGE = 0 && $ROUTING = 0 && $PORT_PAIRS = 0 && -z $SPEED ]] || { echo "--listen-backlog requires a normal workload and 1..4096" >&2; exit 2; }
 command -v nstat >/dev/null
fi
record_listeners() {
 [[ -n $LISTEN_BACKLOG ]] || return 0
 ip netns exec "$R" nstat -asz TcpExtListenOverflows TcpExtListenDrops TcpExtTCPSynRetrans >"$run/proxy-$1.nstat"
 ip netns exec "$S" nstat -asz TcpExtListenOverflows TcpExtListenDrops TcpExtTCPSynRetrans >"$run/backend-$1.nstat"
}
if ((OUTAGE || ROUTING || FAULT)) || [[ -n $SPEED ]]; then
 NODE_OVERRIDE=${NODE_OVERRIDE:-12}
 [[ $NODE_OVERRIDE = 12 || $NODE_OVERRIDE = 100 ]] || { echo "functional cases require --nodes 12 or 100" >&2; exit 2; }
fi
if ((OUTAGE)); then
 [[ -z $SPEED && $ROUTING = 0 && $FAULT = 0 && $FULL = 0 && $TRACE_TCP = 0 && $TRACE_MODE = none && $UNIQUE_PORTS = 0 && $ROUNDS = 1 && -z $VARIANT && -z $FAMILY_OVERRIDE ]] || { echo "--outage is a standalone dual-stack case" >&2; exit 2; }
 CONCURRENCY_OVERRIDE=40 WORKLOAD_OVERRIDE=small VARIANT=candidate-smart
 api_config="api {
 enabled: true
 listen: '127.0.0.1:19527'
 allow_anonymous_loopback: true
}"
fi
if [[ -n $SPEED ]]; then
 [[ ( $SPEED = degraded || $SPEED = limited ) && $ROUTING = 0 && $FAULT = 0 && $FULL = 0 && $TRACE_TCP = 0 && $TRACE_MODE = none && $UNIQUE_PORTS = 0 && $ROUNDS = 1 && ( -z $VARIANT || $VARIANT = candidate-smart ) && ( $FAMILY_OVERRIDE = 4 || $FAMILY_OVERRIDE = 6 ) ]] || { echo "invalid speed check" >&2; exit 2; }
 CONCURRENCY_OVERRIDE=1 WORKLOAD_OVERRIDE=large VARIANT=candidate-smart
fi
if ((ROUTING)); then
 [[ -n $VARIANT && $FULL = 0 && $ROUNDS = 1 && $FAULT = 0 && $TRACE_TCP = 0 && $TRACE_MODE = none && $UNIQUE_PORTS = 0 && ( $FAMILY_OVERRIDE = 4 || $FAMILY_OVERRIDE = 6 ) ]] || { echo "--routing needs one variant and one family" >&2; exit 2; }
 CONCURRENCY_OVERRIDE=1 WORKLOAD_OVERRIDE=small
fi
if ((PORT_PAIRS)); then
 [[ -n $VARIANT && $FULL = 0 && $ROUNDS = 1 && ( $FAMILY_OVERRIDE = 4 || $FAMILY_OVERRIDE = 6 ) ]] || { echo "--port-pairs needs one variant and one family" >&2; exit 2; }
 NODE_OVERRIDE=12 CONCURRENCY_OVERRIDE=1 WORKLOAD_OVERRIDE=small
fi
if ((TRACE_TCP)); then
 [[ $FAULT = 0 && $TRACE_MODE = none ]] || { echo "TCP traces require a separate run" >&2; exit 2; }
 for command in tcpdump ss nsenter nstat; do command -v "$command" >/dev/null; done
fi
if [[ -n $VARIANT ]]; then
 [[ $FAULT = 0 && ( $VARIANT = baseline || $VARIANT = candidate-old || $VARIANT = candidate-smart ) ]] || { echo "invalid single variant or incompatible --fault" >&2; exit 2; }
fi
[[ $EUID = 0 && -x $BASELINE && -x $CANDIDATE && -n $OUT ]]
for command in ip mount unshare python3 sha256sum flock; do command -v "$command" >/dev/null; done
# Even with private mount propagation, dae owns the fixed daens name.
# Serialize benchmark invocations to prevent teardown of a sibling listener.
exec 9>/run/dae-smart-bench.lock
flock -n 9 || { echo "Another dae benchmark is running" >&2; exit 2; }
mkdir -p "$OUT"
[[ ! -e $OUT/metadata.json ]] || { echo "Use a new output directory" >&2; exit 2; }
SCRIPT_DIR=$(cd -- "$(dirname -- "$0")" && pwd)
PREFIX=dsb$$
R=$PREFIX-r C=$PREFIX-c S=$PREFIX-s
PIDS=()
DAEMON=
CGROUP=/sys/fs/cgroup/$PREFIX
TRACE_DIR=
stop_trace() {
 if [[ -n $TRACE_DIR ]]; then
  local event trigger
  if [[ $TRACE_MODE = syscalls ]]; then
   event="$TRACE_DIR/events/raw_syscalls/sys_enter"
   trigger='!hist:keys=id'
  else
   event="$TRACE_DIR/events/syscalls/sys_exit_splice"
   trigger='!hist:keys=common_pid:vals=ret'
  fi
  cat "$event/hist" >"$run/$TRACE_MODE.hist"
  echo "$trigger" >"$event/trigger" 2>/dev/null || true
  rmdir "$TRACE_DIR"
  TRACE_DIR=
 fi
}
start_trace() {
 local dir="/sys/kernel/tracing/instances/$PREFIX" pid filter= comm other
 mkdir "$dir"
 TRACE_DIR=$dir
 if [[ $TRACE_MODE = syscalls ]]; then
  # Include Go threads created after warmup. Run on an isolated guest,
  # with a unique comm. Never record syscall arguments or payloads.
  comm=$(<"/proc/$DAEMON/comm")
  [[ $comm =~ ^[A-Za-z0-9._-]+$ ]] || return 1
  for pid in /proc/[0-9]*/comm; do
   [[ $pid = "/proc/$DAEMON/comm" ]] && continue
   if IFS= read -r other 2>/dev/null <"$pid" && [[ $other = "$comm" ]]; then
    echo "ambiguous daemon comm: $comm" >&2
    return 1
   fi
  done
  echo "hist:keys=id if COMM == \"$comm\"" >"$dir/events/raw_syscalls/sys_enter/trigger"
  return
 fi
 # The splice probe covers only threads present at the end of warmup.
 for pid in /proc/"$DAEMON"/task/*; do
  filter+="${filter:+ || }common_pid == ${pid##*/}"
 done
 [[ -n $filter ]]
 echo "hist:keys=common_pid:vals=ret if ret > 0 && ($filter)" >"$dir/events/syscalls/sys_exit_splice/trigger"
}
TCP_PIDS=()
stop_tcp_trace() {
 local pid
 for pid in "${TCP_PIDS[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
 for pid in "${TCP_PIDS[@]}"; do wait "$pid" || true; done
 TCP_PIDS=()
}
start_tcp_trace() {
 # Only TCP lifecycle flags on the synthetic client leg. Never log payloads.
 local peer="/proc/$DAEMON/root/run/netns/daens" pid
 local filter='tcp port 8080 and ((ip6 and host fd00:200::2 and ip6[53] & 7 != 0) or (ip and host 10.200.0.2 and tcp[13] & 7 != 0))'
 local capture=(tcpdump -nn -tt -S -l -i any "$filter")
 nsenter --net="/run/netns/$R" "${capture[@]}" >"$run/router.flags" 2>"$run/router.capture" &
 TCP_PIDS+=("$!")
 nsenter --net="$peer" "${capture[@]}" >"$run/listener.flags" 2>"$run/listener.capture" &
 TCP_PIDS+=("$!")
 sleep .3
 for pid in "${TCP_PIDS[@]}"; do kill -0 "$pid"; done
 nsenter --net="$peer" nstat -asz >"$run/before.nstat"
}
cleanup() {
 set +e
 stop_tcp_trace
 stop_trace
 [[ -z $DAEMON ]] || kill -TERM "$DAEMON" 2>/dev/null
 for pid in "${PIDS[@]}"; do kill -TERM "$pid" 2>/dev/null; done
 for ns in "$C" "$R" "$S"; do
  ip netns pids "$ns" 2>/dev/null | xargs -r kill -TERM
 done
 sleep 1
 for ns in "$C" "$R" "$S"; do
  ip netns pids "$ns" 2>/dev/null | xargs -r kill -KILL
  ip netns del "$ns" 2>/dev/null
 done
 rmdir "$CGROUP" 2>/dev/null
}
trap cleanup EXIT
trap 'exit 130' INT TERM
mkdir "$CGROUP"
python3 - "$BASELINE" "$CANDIDATE" "$OUT" "$FULL" <<'PY'
import hashlib,json,platform,sys
from pathlib import Path
paths=sys.argv[1:3]
data={"kernel":platform.release(),"platform":platform.platform(),"full":sys.argv[4]=="1",
      "binaries":{p:hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in paths},
      "note":"Synthetic Python nodes and clients share VM CPU. Results measure this setup."}
Path(sys.argv[3],"metadata.json").write_text(json.dumps(data,indent=2))
PY
# All addresses, routes, forwarding and qdiscs exist only in these namespaces.
for ns in "$R" "$C" "$S"; do ip netns add "$ns"; ip -n "$ns" link set lo up; done
ip -n "$R" link add lan type veth peer name client
ip -n "$R" link set client netns "$C"
ip -n "$R" link add uplink type veth peer name server
ip -n "$R" link set server netns "$S"
for spec in "$R lan 10.200.0.1/24 fd00:200::1/64" "$C client 10.200.0.2/24 fd00:200::2/64" "$R uplink 198.18.0.1/24 fd00:201::1/64" "$S server 198.18.0.2/24 fd00:201::2/64"; do
 read -r ns dev addr4 addr6 <<<"$spec"
 ip -n "$ns" addr add "$addr4" dev "$dev"
 ip -n "$ns" -6 addr add "$addr6" dev "$dev" nodad
 ip -n "$ns" link set "$dev" up
done
ip -n "$C" route add default via 10.200.0.1
ip -n "$C" -6 route add default via fd00:200::1
# Only the routing test adds return routes for its direct destination.
# Other cases cannot complete if the client bypasses transparent capture.
ip netns exec "$R" sysctl -qw net.ipv4.ip_forward=1 net.ipv6.conf.all.forwarding=1
backend=("$SCRIPT_DIR/synthetic.py" backend)
proxies=("$SCRIPT_DIR/synthetic.py" nodes --nodes 100)
if [[ -n $LISTEN_BACKLOG ]]; then
 proxies+=(--listen-backlog "$LISTEN_BACKLOG")
 backend+=(--listen-backlog "$LISTEN_BACKLOG")
 echo "$LISTEN_BACKLOG" >"$OUT/listen-backlog.txt"
fi
direct_rule=
if [[ $SPEED = degraded ]]; then proxies+=(--speed-check degraded); fi
if [[ $SPEED = limited ]]; then backend+=(--speed-check limited); fi
if ((OUTAGE)); then
 ip -n "$S" addr add 198.18.0.4/24 dev server
 ip -n "$S" -6 addr add fd00:201::4/64 dev server nodad
 proxies+=(--extra-targets 198.18.0.4,fd00:201::4)
 backend+=(--extra-targets 198.18.0.4,fd00:201::4)
fi
if ((ROUTING)); then
 ip -n "$S" addr add 198.18.0.3/24 dev server
 ip -n "$S" -6 addr add fd00:201::3/64 dev server nodad
 ip -n "$S" route add 10.200.0.2/32 via 198.18.0.1
 ip -n "$S" -6 route add fd00:200::2/128 via fd00:201::1
 direct_rule="dip(198.18.0.3/32, 'fd00:201::3/128') -> direct"
 backend=("$SCRIPT_DIR/routing.py" backend)
fi
if ((FAULT)); then
 [[ $FULL = 0 && $ROUNDS = 1 && ( $FAMILY_OVERRIDE = 4 || $FAMILY_OVERRIDE = 6 ) ]] || { echo "--fault requires a single --family 4 or 6"; exit 2; }
 CONCURRENCY_OVERRIDE=1 WORKLOAD_OVERRIDE=small
 backend=("$SCRIPT_DIR/fault.py" backend "$OUT")
 proxies=("$SCRIPT_DIR/fault.py" nodes "$OUT" "$NODE_OVERRIDE")
fi
ip netns exec "$S" python3 "${backend[@]}" >"$OUT/backend.jsonl" 2>&1 &
PIDS+=("$!")
ip netns exec "$R" python3 "${proxies[@]}" >"$OUT/nodes.jsonl" 2>&1 &
PIDS+=("$!")
sleep 1
for logfile in backend nodes; do
 grep -q '"kind": "ready"' "$OUT/$logfile.jsonl" || { cat "$OUT/$logfile.jsonl" >&2; exit 1; }
done
if ((FULL)); then NODE_COUNTS=(1 12 100); CONCURRENCIES=(1 32 256); FAMILIES=(4 6); else
 NODE_COUNTS=(1); CONCURRENCIES=(1); FAMILIES=(4)
fi
[[ -z $NODE_OVERRIDE ]] || IFS=, read -ra NODE_COUNTS <<<"$NODE_OVERRIDE"
[[ -z $CONCURRENCY_OVERRIDE ]] || IFS=, read -ra CONCURRENCIES <<<"$CONCURRENCY_OVERRIDE"
[[ -z $FAMILY_OVERRIDE ]] || IFS=, read -ra FAMILIES <<<"$FAMILY_OVERRIDE"
WORKLOADS=(small large udp)
[[ -z $WORKLOAD_OVERRIDE ]] || IFS=, read -ra WORKLOADS <<<"$WORKLOAD_OVERRIDE"
for n in "${NODE_COUNTS[@]}"; do [[ $n =~ ^[0-9]+$ && $n -ge 1 && $n -le 100 ]]; done
for n in "${CONCURRENCIES[@]}"; do [[ $n =~ ^[0-9]+$ && $n -ge 1 && $n -le 256 ]]; done
for n in "${FAMILIES[@]}"; do [[ $n = 4 || $n = 6 ]]; done
for n in "${WORKLOADS[@]}"; do [[ $n = small || $n = large || $n = stream || $n = udp ]]; done
WARMUP_PORTS=() MEASURE_PORTS=()
if ((UNIQUE_PORTS)); then
 [[ -n $VARIANT && $PORT_PAIRS = 0 && $FULL = 0 && $ROUNDS = 1 && ${#NODE_COUNTS[@]} = 1 && ${#FAMILIES[@]} = 1 && ${#CONCURRENCIES[@]} = 1 && ${#WORKLOADS[@]} = 1 && ${WORKLOADS[0]} != udp ]] || { echo "--unique-ports requires a single TCP case and --variant" >&2; exit 2; }
 WARMUP_PORTS=(--port-range 10000 20000 --sites "$SITES")
 MEASURE_PORTS=(--port-range 20000 65000 --sites "$SITES")
 echo "$SITES" >"$OUT/sites.txt"
fi
if ((TRACE_TCP)) && [[ " ${WORKLOADS[*]} " == *" udp "* ]]; then
 echo "--trace-tcp requires a TCP workload" >&2
 exit 2
fi
REUSE_UDP_ARGS=()
if ((REUSE_UDP)); then
 [[ ${#WORKLOADS[@]} = 1 && ${WORKLOADS[0]} = udp && $FULL = 0 && $OUTAGE = 0 && $ROUTING = 0 && $FAULT = 0 && -z $SPEED && $PORT_PAIRS = 0 && $UNIQUE_PORTS = 0 && $TRACE_TCP = 0 && $TRACE_MODE = none ]] || { echo "--reuse-udp requires a standalone UDP workload" >&2; exit 2; }
 REUSE_UDP_ARGS=(--reuse-udp)
fi
MANIFEST_JSON="$OUT/manifest.json"
MANIFEST_TSV="$OUT/manifest.tsv"
python3 - "$MANIFEST_JSON" "$MANIFEST_TSV" "$ROUNDS" "$VARIANT" "$FAULT" "$WARMUP" "$SECONDS_PER_RUN" \
 "${NODE_COUNTS[*]}" "${CONCURRENCIES[*]}" "${FAMILIES[*]}" "${WORKLOADS[*]}" <<'PY'
import itertools, json, sys
from pathlib import Path
out_json, out_tsv, rounds, variant_override, fault, warmup, seconds, *arrays = sys.argv[1:]
nodes = [int(x) for x in arrays[0].split()]
concurrencies = [int(x) for x in arrays[1].split()]
families = [int(x) for x in arrays[2].split()]
workloads = arrays[3].split()
rounds = int(rounds)
variants = ["baseline", "candidate-old", "candidate-smart"]
if variant_override:
    variants = [variant_override]
if fault == "1":
    variants = ["candidate-smart"]
orders = [list(p) for p in itertools.permutations(variants)] if len(variants) == 3 else [list(variants)]
round_orders = [orders[(r-1) % len(orders)] for r in range(1, rounds+1)]
cases = []
for n in nodes:
    for c in concurrencies:
        for family in families:
            for workload in workloads:
                for r in range(1, rounds+1):
                    for pos, variant in enumerate(round_orders[r-1]):
                        case = f"{variant}-n{n}-c{c}-v{family}-{workload}-r{r}"
                        cases.append(dict(case=case, run_id=case, nodes=n, concurrency=c,
                                          family=family, workload=workload, round=r,
                                          variant=variant, position=pos,
                                          order=round_orders[r-1]))
manifest = dict(schema=1, parameters=dict(
    nodes=nodes, concurrencies=concurrencies, families=families, workloads=workloads,
    rounds=rounds, variants=variants, warmup=float(warmup), seconds=float(seconds)),
    orders=round_orders, cases=cases)
Path(out_json).write_text(json.dumps(manifest, indent=2))
with Path(out_tsv).open("w") as stream:
    for case in cases:
        stream.write("\t".join(str(case[key]) for key in (
            "case", "nodes", "concurrency", "family", "workload", "round", "variant"))+"\n")
PY
while IFS=$'\t' read -r run_id nodes concurrency family workload round variant <&3; do
      run="$OUT/$run_id"
      mkdir -p "$run/state"
      binary=$CANDIDATE policy=min_moving_avg
      if [[ $variant == baseline ]]; then binary=$BASELINE; fi
      if [[ $variant == candidate-smart ]]; then policy=smart; fi
      config="$run/config.dae"
      cat >"$config" <<EOF
$api_config
global {
 lan_interface: lan
 auto_config_kernel_parameter: true
 disable_waiting_network: true
 log_level: warn
 dial_mode: domain+
 sniffing_timeout: 100ms
 check_interval: 5m
 tcp_check_url: 'http://198.18.0.2:8080/small,198.18.0.2,fd00:201::2'
 tcp_check_http_method: HEAD
 udp_check_dns: '198.18.0.2:53,198.18.0.2,fd00:201::2'
 check_dns_tcp: false
 bootstrap_resolver: '198.18.0.2:53'
 bpf_conn_state_map_size: 262144
}
node {
EOF
      for ((node=0;node<nodes;node++)); do echo " 'socks5://127.0.0.1:$((11000+node))#node$node'" >>"$config"; done
      cat >>"$config" <<EOF
}
group {
 bench {
  policy: $policy
 }
}
dns {
 upstream {
  local: 'udp://198.18.0.2:53'
 }
 routing {
  request { fallback: local }
  response { fallback: accept }
 }
}
routing {
 $direct_rule
 fallback: bench
}
EOF
      chmod 600 "$config"
      "$binary" validate -c "$config" >"$run/validate.log" 2>&1 || { cat "$run/validate.log"; exit 1; }
      # Fresh bpffs and learning directory per case. Mount propagation is private.
      (
      echo "$BASHPID" >"$CGROUP/cgroup.procs"
      exec ip netns exec "$R" unshare --mount --propagation private bash -c '
       set -e
       mount -t cgroup2 cgroup2 /sys/fs/cgroup
       mount -t bpf bpf /sys/fs/bpf
       mkdir -p /var/lib/dae
       mount --bind "$1/state" /var/lib/dae
       exec "$2" run --disable-pidfile --disable-sudo -c "$1/config.dae"
      ' _ "$run" "$binary" >"$run/dae.log" 2>&1
      ) &
      DAEMON=$!
      sleep 2
      kill -0 "$DAEMON" 2>/dev/null || { cat "$run/dae.log"; exit 1; }
      if ((OUTAGE)); then
       ip netns exec "$C" python3 "$SCRIPT_DIR/outage.py" "$OUT" "$R" >"$run/outage.json"
       kill -TERM "$DAEMON"
       wait "$DAEMON" || true
       DAEMON=
       python3 "$SCRIPT_DIR/report.py" learning "$run" small
       python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); want=[2,2,1,1]; sys.exit(s["real_samples"] != sum(want) or s.get("real_samples_by_bucket") != want)' "$run/learning.json"
       exit 0
      fi
      host=198.18.0.2
      [[ $family = 4 ]] || host=fd00:201::2
      if [[ -n $SPEED ]]; then
       ip netns exec "$C" python3 "$SCRIPT_DIR/speed.py" "$OUT" "$host" "$SPEED" >"$run/speed.json"
       kill -TERM "$DAEMON"
       wait "$DAEMON" || true
       DAEMON=
       python3 "$SCRIPT_DIR/report.py" learning "$run" large
       exit 0
      fi
      if ((ROUTING)); then
       ip netns exec "$C" python3 "$SCRIPT_DIR/routing.py" client "$OUT" "$family" "$binary" "$DAEMON" "$config" "$policy" >"$run/routing.json"
       kill -TERM "$DAEMON"
       wait "$DAEMON" || true
       DAEMON=
       if [[ $policy = smart ]]; then
        python3 "$SCRIPT_DIR/report.py" learning "$run" small
        python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); sys.exit(s["real_samples"] != 2 or s["sites"] != 1)' "$run/learning.json"
       fi
       exit 0
      fi
      if ((FAULT)); then
       ip netns exec "$C" python3 "$SCRIPT_DIR/fault.py" client "$OUT" "$family" >"$OUT/fault.json"
       kill -TERM "$DAEMON"
       wait "$DAEMON" || true
       DAEMON=
       python3 "$SCRIPT_DIR/report.py" learning "$run" small
       exit 0
      fi
      if ((TRACE_TCP)); then start_tcp_trace; fi
      if ((PORT_PAIRS)); then
       ip netns exec "$C" python3 "$SCRIPT_DIR/synthetic.py" port-pairs --host "$host" >"$run/pairs.jsonl"
       nsenter --net="/proc/$DAEMON/root/run/netns/daens" ss -Hnto state time-wait >"$run/listener.tw"
       if ((WAIT_TW)); then
        cp "$run/listener.tw" "$run/remaining.tw"
        deadline=$((SECONDS+85))
        while grep -Eq ':2100[0-3] ' "$run/remaining.tw"; do
         ((SECONDS < deadline)) || { echo "TIME_WAIT has not expired"; exit 1; }
         sleep 1
         nsenter --net="/proc/$DAEMON/root/run/netns/daens" ss -Hnto state time-wait >"$run/remaining.tw"
        done
        ip netns exec "$C" python3 "$SCRIPT_DIR/synthetic.py" after-expiry --host "$host" >>"$run/pairs.jsonl"
       fi
       sleep .2
       stop_tcp_trace
       python3 "$SCRIPT_DIR/report.py" handshakes "$run"
       exit 0
      fi
      ip netns exec "$C" python3 "$SCRIPT_DIR/synthetic.py" client --seconds "$WARMUP" --concurrency "$concurrency" --host "$host" --workload "$workload" "${REUSE_UDP_ARGS[@]}" "${WARMUP_PORTS[@]}" >"$run/warmup.jsonl"
      if [[ $TRACE_MODE != none ]]; then start_trace; fi
      record_listeners before
      python3 "$SCRIPT_DIR/report.py" sample "$DAEMON" "$run/process.json" "$CGROUP" &
      sampler=$!
      ip netns exec "$C" python3 "$SCRIPT_DIR/synthetic.py" client --seconds "$SECONDS_PER_RUN" --concurrency "$concurrency" --host "$host" --workload "$workload" --id-stream "$run/client-ids.txt" "${REUSE_UDP_ARGS[@]}" "${MEASURE_PORTS[@]}" >"$run/client.jsonl"
      stop_trace
      kill -TERM "$sampler"
      wait "$sampler" || true
      record_listeners after
      if ((TRACE_TCP)); then
       nsenter --net="/proc/$DAEMON/root/run/netns/daens" nstat -asz >"$run/after.nstat"
       nsenter --net="/proc/$DAEMON/root/run/netns/daens" ss -Hnto state time-wait >"$run/listener.tw"
       sleep .2
       stop_tcp_trace
       python3 "$SCRIPT_DIR/report.py" handshakes "$run"
      fi
      kill -TERM "$DAEMON"
      wait "$DAEMON" || true
      DAEMON=
      python3 "$SCRIPT_DIR/report.py" case "$run"
      if [[ $variant = candidate-smart ]]; then
        python3 "$SCRIPT_DIR/report.py" learning "$run" "$workload"
      fi
done 3<"$MANIFEST_TSV"
python3 "$SCRIPT_DIR/report.py" summary "$OUT"
