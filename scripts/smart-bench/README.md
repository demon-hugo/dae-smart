# Smart 隔离端到端基准

`--routing`、`--fault`、`--speed-check` 和 `--outage` 默认使用 12 个节点。加上 `--nodes 100` 可以覆盖大组的服务出口复用逻辑。每次只选一种规模，故障注入会为全部候选创建独立监听端口。

使用 `--sites 128 --unique-ports` 让 TCP 客户端按源端口轮换独立的合成站点，默认只有一个站点。可指定 1 至 45000 个站点。预热和正式测量使用独立端口段。每个新域名都映射到隔离网络内原有的同一地址族后端。请求标识含站点编号，脚本检查测量期站点覆盖数并记录走过多个出口的站点数量。超过 Smart 的 4096 条记忆上限后，同一站点再次访问可能需要重新选路。

普通吞吐测试可选 `--listen-backlog 100` 或 `--listen-backlog 512`。两者都为合成 SOCKS5 和 HTTP 服务设置相同的监听队列长度，并通过 nstat 在测量前后分别记录代理和后端网络命名空间的 ListenOverflows、ListenDrops 与 TCPSynRetrans。比较同一目录下 `proxy-before.nstat` 和 `proxy-after.nstat` 的计数差，后端使用 `backend-*.nstat`。未指定时保留默认长度 100 并跳过计数。该参数不修改系统 sysctl 或 dae 监听队列。

在专用 Linux 测试 VM 内以 root 执行。依赖 Python 3、iproute2、util-linux、可写 cgroup v2 和支持 dae 的内核。传入已用相同编译器和选项构建的两个二进制。脚本不下载、不升级或构建软件。

```sh
bash scripts/smart-bench/run.sh \
  --baseline /absolute/path/dae-v2.1.3 \
  --candidate /absolute/path/dae-smart \
  --out /absolute/path/new-results \
  --seconds 5 --warmup 2 --rounds 1
```

默认 smoke 为 1 个节点、1 并发、IPv4，三类业务分别比较原版、候选原策略、候选 Smart，共 9 次。每次独立启动，学习状态从空开始。可传入逗号分隔的范围。

```sh
bash scripts/smart-bench/run.sh \
  --baseline /absolute/path/dae-v2.1.3 \
  --candidate /absolute/path/dae-smart \
  --out /absolute/path/new-results \
  --nodes 1,12 --concurrency 1,32 --family 4,6 \
  --workloads small,large,udp --seconds 10 --warmup 5 --rounds 2
```

`--full` 选用 1/12/100 节点、1/32/256 并发、IPv4/IPv6、三类业务、12 轮、30 秒预热和 120 秒测量，共 1944 次，纯测试时长约 81 小时。其后的范围和时间参数可缩减矩阵。运行前生成 `manifest.json` 与 `manifest.tsv`，轮次按六个版本排列均衡轮换；汇总要求完整清单、全部通过且无缺项，否则以失败退出。`report.py summary` 同步写入 `passed` 与 `failures`。

三个全新网络命名空间分别用于客户端、dae 路由器、后端。客户端默认路由只存在于客户端命名空间，VM 原有网卡、默认路由和策略不改。后端没有回客户端的路由，以防未捕获流量正常绕过。全部代理仅允许 198.18.0.2 或 fd00:201::2 的 53/8080/9000 端口，域名 bench4.test、bench6.test 仅由合成代理映射。HTTP 首响应和完成时间、UDP 回显只针对本地后端。

dae 运行在私有 mount namespace，使用独立 bpffs 和独立学习目录。不会写生产 pidfile。退出时清理本次命名空间、进程、veth 和 cgroup，保留输出供检查。SIGKILL 或主机宕机无法执行 trap，可通过结果中前缀识别本次残留。

每次保留 config.dae、validate.log、dae.log、客户端原始结果与进程采样，全部节点和后端事件集中存放在结果根目录。CPU 来自独立 cgroup 的测量窗口差值，RSS 每 100 ms 采样。结果含每成功请求 CPU、核占比、RSS 峰值、有效 MiB/s、连接和首响应的 p50/p95/p99、错误数、后端重复交付及缺失代理证据数。每次成功请求另写 `client-ids.txt` 全量 ID 流；延迟原始样本最多保留前 10 万条，同时按全部成功请求合并直方图并写逐秒成功计数，退出前核对直方图计数与成功数一致。`report.py case` 严格比较客户端样本/ID 流、代理应用请求与后端请求 ID 多重集，校验响应请求标识与内容长度，并拒绝缺项、重复、坏行、跨窗迟到和被截断且无 ID 流的证据。任何失败或零成功将停止，不能把失败吞吐作为性能改善。results.csv 含逐次数据，summary.json 含中位数、范围、通过标志及相对原版变化。

Python 节点、日志与 Python 客户端共用 VM 的两核配额，可能先达到瓶颈。吞吐结果必须报告这一限制。延迟最多保留前 100000 个样本，截断时设置 samples_truncated。smoke 不验证 1 小时和 24 小时学习，不覆盖掉线切换、重载或自动化故障注入。这些应结合控制层单元测试和专门故障测试验收。当前脚本用于正常流量的三组资源和路径对照。

不需要 root 的本地协议自测可运行以下命令。

```sh
PYTHONDONTWRITEBYTECODE=1 python3 scripts/smart-bench/selftest.py
bash -n scripts/smart-bench/run.sh
```

## 断开节点监听的故障试验

```sh
bash scripts/smart-bench/run.sh \
  --baseline /absolute/path/dae-v2.1.3 --candidate /absolute/path/dae-smart \
  --out /absolute/path/fault4 --fault --family 4
```

另用新目录和 `--family 6` 验证 IPv6。该模式只运行候选 Smart，固定 12 个合成节点，单次启动。先保持一条收到前 4 字节的连接，同时发起 32 个同服务请求，核对代理记录。随后只关掉该 SOCKS5 实例的监听，保留已接受的套接字。要求下一请求经其他出口成功，最早的连接继续收到后 4 字节，全部 34 个请求标识各交付一次。脚本将结果保存到 fault.json，另用 learning.json 检查退出后的样本。套接字读写使用合成的字节序列，未调用任何外部服务。

性能模式小请求和 UDP 每个工作线程在请求间等待 5 ms，大请求连续传输 2 MiB 响应。连接耗时只量客户端到透明接入点的握手，首响应还包含代理拨号及后端往返。只比较同一参数、相同预热设置且成功的完整三组。若高连接速率出现超时，保留日志并按协议族和负载分别启动脚本复测，每次使用全新结果目录。请勿分发 state 子目录中的密钥或快照。

## TCP 性能对照

`--variant baseline` 只跑原版 min_moving_avg，`--variant candidate-old` 只跑候选版 min_moving_avg，`--variant candidate-smart` 只跑候选版 Smart。要验证同一策略修改前后的差异，将两个版本分别作为 candidate 执行，保存各自的 metadata.json。单独的 `--workloads stream` 使用每次 32 MiB 的响应，不改变默认矩阵。

```sh
bash scripts/smart-bench/run.sh \
  --baseline /absolute/path/dae-v2.1.3 --candidate /absolute/path/dae-smart \
  --out /absolute/path/stream4-new --variant candidate-smart \
  --nodes 12 --family 4 --workloads stream --warmup 1 --seconds 4
```

可选的 `--trace-syscalls` 只用于专用 Linux VM 的单独诊断。要求内核支持 tracefs 的 `raw_syscalls/sys_enter`、直方图和 `COMM` 过滤。使用没有同名进程的专用二进制文件，以内核显示的线程名为准，注意名称可能截断。测量期间应禁止其他同名进程启动。脚本拒绝预热结束时已经存在的同名进程，按系统调用编号统计次数，保存在 `syscalls.hist`，不记录参数或载荷。新线程使用相同名称时也能计入。线程改名会漏计，分析前核对 `Dropped` 和 `connect` 次数。按测试架构的系统调用表解释编号。与 `--trace-splice`、`--trace-tcp` 互斥。追踪结果不用于吞吐比较。

可选的 `--trace-splice` 仅用于专用 Linux 测试 VM 的单独诊断，依赖已挂载且可写的 tracefs、syscalls 事件和直方图触发器。创建独立 tracing instance，按预热结束时的 dae 线程编号汇总返回正数的 splice，结果写入 splice.hist。后启动的线程可能未计入。同一段数据进出管道各计一次，因此不能把返回值总和当作有效吞吐。不要混用开启追踪和关闭追踪的性能结果。

## 短连接与端口复用诊断

每次运行独占测试机上的 `/run/dae-smart-bench.lock`。dae 使用固定的 daens 名称，请勿在运行真实 dae 服务的机器上启动测试。仍使用独立测试 VM 和合成目标。

- `--trace-tcp` 依赖 tcpdump、ss、nstat、nsenter。只在本次路由器与监听网络命名空间记录合成客户端到 8080 端口的 SYN、FIN、RST 文本摘要，以及监听端计数和 TIME_WAIT 快照。未导出载荷。配合单项 TCP 工作负载使用。handshakes.json 按源端口和初始序列号区分历史连接和 SYN 重传，失败记录来自客户端，包括预热。日志只保存每阶段前 8 条错误，完整错误数以各阶段统计为准。
- `--port-pairs` 固定 12 个节点、一个地址族、一个版本。四次初始请求等服务端先发 FIN，随后交错测试原端口和新端口。每次是独立的合成请求，有不同请求标识。`--wait-tw` 还会等待原端口从监听侧 TIME_WAIT 表中消失，再使用这四个端口。超时会保留结果并返回非零退出码。仅用于复现，不应合入吞吐统计。
- `--unique-ports` 只用于独立的单组 TCP 对照。预热从 10000 开始，测量从 20000 开始，端口不重复，范围用尽直接失败。默认压测仍由内核选择源端口。此选项改变客户端行为，不代表透明代理已经解决端口复用问题。
- `--reuse-udp` 只用于独立 UDP 负载。每个客户端工作线程复用一个 UDP 套接字连续发送，每个数据报仍携带唯一请求标识并逐包核对回显；用于高量唯一交付与直方图验收，不改变普通 UDP 压测每次请求新建套接字的默认口径。该模式与 `--outage`、`--speed-check`、`--routing`、`--fault`、`--unique-ports`、`--full` 及多业务矩阵互斥。
- 逐请求计算连接、握手完成到收到首批响应、首批响应到读完三段，再独立计算分位数。对应字段为 connect_ms、post_connect_ms、transfer_ms。response_ms 仍从连接前开始。各段的 p95 不能直接相加。对 256 B 响应，末段经常只包含客户端解析与校验耗时。

```sh
bash scripts/smart-bench/run.sh \
  --baseline /absolute/path/dae-v2.1.3 --candidate /absolute/path/dae-smart \
  --out /absolute/path/reuse6 --variant candidate-smart --family 6 --wait-tw

bash scripts/smart-bench/run.sh \
  --baseline /absolute/path/dae-v2.1.3 --candidate /absolute/path/dae-smart \
  --out /absolute/path/unique6 --variant candidate-smart --family 6 --unique-ports \
  --nodes 12 --workloads small --warmup 1 --seconds 2
```

## DNS、直连、重载与速度归因

以下模式分别使用新的输出目录，每次只跑一个地址族。传入与前面相同的 `--baseline`、`--candidate` 和 `--out`。可将 `--family 4` 替换为 `--family 6`。

| 额外参数 | 验证方法 |
| --- | --- |
| `--routing --family 4 --variant candidate-smart` | 用不存在的 DNS 目标测试透明拦截，核实合成解析结果。为专用直连目标添加测试命名空间内的返回路由，后端必须看到原始客户端 IP 且代理日志无对应请求。保留一条代理连接，反转节点配置后对测试 PID 执行 reload，检查原连接的后半段字节和新请求。也可选择 baseline、candidate-old |
| `--speed-check degraded --family 4` | 仅在最初选中的合成 SOCKS5 节点转发首块响应之后加延迟。三次预热、三次变慢、两次备用验证、第九次检查选择 |
| `--speed-check limited --family 4` | 在合成后端发送首块响应之后加延迟，覆盖所有出口，检查是否回到原出口 |

速度模式每次使用 9 个独立的 2 MiB 响应。前三次延迟 100 ms，故障期延迟 850 ms。每次都验证代理与后端的唯一请求标识以及完整响应长度。speed.json 记录的是客户端完成时间减首响应时间，和策略内部的首 MiB 时间口径不同。routing.json 记录两个阶段的 DNS、直连和出口结果。learning.json 只记录快照的聚合数量。

## 双栈故障和恢复

传入基础参数 `--baseline`、`--candidate`、新的 `--out` 和 `--outage`。此模式在一个 Smart 进程内同时跑 IPv4 和 IPv6，不指定单独的 family 或 variant。测试目录沿用首个地址族的名称。仅本模式在路由器网络命名空间的 127.0.0.1:19527 临时开启允许本地匿名读取的 API，未开放配置写入。

20 个独立测试站点各发出一对双栈 HTTP 请求。合成代理把 v4.outageN.test 和 v6.outageN.test 映射到专用后端。后端只对 /outage 延迟 5 秒再发首字节。客户端复核全部响应，3.8 秒和延迟响应到达后分别查询组详情。TCP 主动冻结且无流量 UDP 空闲冻结时，逐阶段断言冻结状态互斥与冻结毫秒守恒。下一个 10 秒窗每个地址族再发 2 个新请求，验证 TCP 恢复、无流量 UDP 仍空闲。随后依次向两个地址族各发第一笔 UDP 活动（空闲转活跃但仍冻结）及下一窗不同目标 IP 的 UDP 请求，验证活动/空闲互斥、累计时间守恒和连续两窗后的 UDP 恢复；检查每个 TCP/UDP 标识在代理和后端各恰好一次，双栈 20 对站点出口共享为 20/20。退出后检查快照 TCP 恢复样本每族 2 个、UDP 恢复样本每族 1 个。若测试机调度停顿导致跨窗，保留原始结果，另用新目录复查。

100 节点短连接压力对照使用 `--variant candidate-smart --nodes 100 --concurrency 256 --family 6 --workloads small --unique-ports --warmup 1 --seconds 2`。对照时改用 baseline，分别重复 32 和 256 并发及两种地址族。每次独立启动，测量截止后等待在途请求完成，速率按实际持续时间计算。
