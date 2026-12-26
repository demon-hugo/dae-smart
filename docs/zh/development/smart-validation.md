# Smart 策略实施与验证

最新测试见[双核 8192 站点尾延迟](smart-tail.md)。前两轮记录了[双核 TCP 拨号和转发](smart-tcp.md)和[多站点轮换及容量压力](smart-rotation.md)。双核环境下先验证了 [BBRv3 与服务出口复用](smart-bbr3-vm.md)，随后复测了[小组开销和高并发吞吐](smart-small.md)。

> 本页记录首版。后续 Linux TCP 复制路径修复和分轮复测见 [Smart splice 验证](smart-splice.md)。源端口复用、选路优化、双栈压力、重载及故障保护见[短连接验证](smart-short-connections.md)。双核环境下的内存复用、端到端复测及 BBRv3 独立实验见[双核对照](smart-two-cpu.md)。

基于 [dae v2.1.3](https://github.com/daeuniverse/dae/releases/tag/v2.1.3) 的开发分支。参见[调用链审查](smart-audit.md)与[设计和完整验收目标](smart-design.md)。仅对照 [Surge 公开手册](https://manual.nssurge.com/policy-groups/smart.html)及[版本说明](https://nssurge.com/support/mac/release-notes)。权重、阈值、6+6 调度、服务清单及归因判断均为独立实现，不保证与 Surge 的内部算法或逐次选择相同。

## 试用与回退

在隔离环境已有的配置中，只更改要试用的出站组。保留现有节点过滤器、DNS、路由和直连规则，先用候选二进制执行 `dae validate -c /path/to/config.dae`。

```dae
group {
    Smart {
        policy: smart
        smart_priority: "Premium:0.9;Backup:1.3"
        smart_disabled: "^Maintenance-"
    }
}
```

- 两行 smart_ 字段均可省略。名称按 Go 正则依次匹配，首个命中决定成本乘数，越低越优。禁用优先，可用节点为空时返回选择错误。禁用通过重载生效。临时选定、清除沿用原组覆盖接口，可分 TCP、UDP 或同时操作，覆盖不改写自动租约。回退时恢复原策略并删除这两个字段，再用原版校验。
- 组详情的 `runtime.smart` 返回聚合计数。按 tcp4、tcp6、udp4、udp6 分别用 response_samples 与 selections 的同后缀值估算首响应覆盖率。用 retrans_samples、mib_samples 分别除以两类 TCP 选择数之和估算重传及首 MiB 覆盖率。分母包含未拨通和未完成的选择，使用同一进程的足够长时间窗口。missing_tcp_offload、missing_retrans_shared_or_opaque、missing_mib_short 和 missing_mib_backpressure 等说明缺测原因。指标不含域名。当前节点为临时覆盖或近 30 分钟的高频选择，单次请求可能走其他出口。
- 默认状态目录为 `/var/lib/dae/smart`，目录权限 0700，文件 0600。标识使用本地密钥计算 HMAC，快照校验完整性，数值未加密。每分钟与正常退出时保存，异常掉电可能损失最近一分钟。目录不可用或校验失败时仅内存运行，检查 persistence_errors 和日志。不要上传密钥、订阅、快照或真实业务日志。

## 实际调用与设计差异

1. `control/dial.go` 在路由定组后调用 `DialerGroup.SelectSmart`。DNS、只读查询和原策略不创建学习凭证。首选按服务共享，例外按请求网络桶隔离。无域名不按 IP 推断站点。服务关联仅覆盖源码 site.go 明列的 Google、Microsoft、OpenAI 域名。TCP 拨号失败和 UDP 建端失败才允许在共享预算内换节点，最多尝试三个不同候选（一次首拨加两次备用重试）。进入应用写入后不重放；UDP 缓存在当前包真正写出前发现双向静默时可写前重建旧会话，不重放已写数据。已建立流不因评分改变被主动关闭。
2. `control/smart_flow.go` 观察用户态 TCP 和可归因 UDP，保留内核卸载。重传仅统计能证明独占的 Linux TCP socket，无法透视的代理封装可能完全缺测。首 MiB 使用下行读取跨过阈值的时刻，包含协议头和同一连接上的复用流量。超过 250 ms 的读取间隙排除。速度按注册域和 TCP 地址族记录，24 小时最小值队列超过 64 项重新预热。备用验证等待后续真实请求，跨出口同慢只能推断站点或共享链路受限。
3. `control/smart_probe.go` 驱动启动轮和每 5 分钟一轮的检查，各组首轮与后续轮均按组序号在 24 秒错峰窗口内错开。小组全测，大组选择最近 30 分钟最常用的 6 个及其余最久未尝试的 6 个。共享同一拨号器时复用 30 秒内的完整轮次，普通组（含 fixed/select）保留原周期且共享实例不占 Smart 6+6 名额。重复订阅按稳定节点身份和探测配置去重，同链接同目标合并、不同目标不合并，使用次数取最大；禁用项跳过。仅实际提交或执行的任务（含探测失败）更新尝试时间，池过载或未执行不更新。探测身份（稳定节点与探测配置）不同的独立实例不做跨实例合并。手动组探测遍历可用成员。UDP DNS 探测不写业务延迟。
4. `component/outbound/smart` 按组加锁，每次扫描成员并对已知延迟排序取中位数，尚未实现设计中的分片和常数时间命中。逐桶记录候选/确认成员、期限和序号；写盘前只用已确认成员重建例外字段，旧快照从成功样本推断或回退短期候选。跨重载按目录和组名共享引擎及写入者，按稳定身份匹配节点。每组限制 4096 个服务、8192 个节点、4096 条速度记录，64 MiB 限制作用于单份快照，进程总内存可能更高。
5. 10 秒内至少三个节点和两个服务失败且失败率达到 80% 时冻结对应网络桶，两个桶触发时扩展到全组；静默与硬失败分别计数，纯 IP 静默不单独贡献跨站阈值，跨站硬失败仍可触发。冻结只回滚窗口增量并丢弃对应待定惩罚，保留窗口前已有冷却，恢复后不复活旧证据。错误惩罚不持久化。恢复依赖连续两个 10 秒窗内来自不同节点或服务的成功反馈。小组、纯 IP 或低流量下证据可能不足。未额外发起专用的 30 秒恢复流量。指标提供冻结状态、恢复次数、重试、缺测计数及按桶冻结证据构成，不记录原始地址。后续版本已增加按网络桶累计的 frozen_ms_tcp4、frozen_ms_tcp6、frozen_ms_udp4、frozen_ms_udp6，包含当前尚未结束的冻结时间，单位为毫秒。逐次探测复用仍未计数。

## 2026-12-17 验证记录

独立 Debian 13 测试 VM，2 核、4 GiB，内核 6.12.122+deb13-amd64，Go 1.27.5 linux/amd64。两组二进制使用相同的上游 eBPF 生成物和构建选项。所有 eBPF 流量试验通过独立的客户端、路由器、后端网络命名空间，代理和服务均为本地合成实例。

| 检查 | 已观察结果 |
| --- | --- |
| P0/P1 门槛 | 先通过 outbound、dialer、smart、control、cmd 的定向竞态测试，再加入速度学习 |
| 最终构建 | `go test ./... -timeout 180s` 和 `go test -race ./... -timeout 240s` 分别 25 个有测试的包通过，含 Go 缓存复用。`go vet ./...` 无诊断 |
| 配置与状态 | 合法配置通过 validate，非正乘数被拒绝。测试覆盖损坏、权限、符号链接、进程内重载、重排节点、重新打开快照及并发写入 |
| 确定性故障测试 | 单次慢响应与连续退化、1000 个并发选择、跨域共用、网络桶冻结及恢复、静默迟到、部分写失败、覆盖和取消、短流、回压、24 小时过期、备用更快及两边同慢 |
| IPv4 实际转发 | 32 个并发请求均沿用节点 4。关闭监听后下一请求经节点 2 完成。已建立连接继续按序收齐 8 字节。34 次唯一交付，0 重复，退出快照中 34 个响应样本 |
| IPv6 实际转发 | 同样步骤，节点 8 切到节点 5。34 次唯一交付，0 重复，原连接完整，退出快照中 34 个响应样本 |

复现见[隔离基准脚本](../../../scripts/smart-bench/README.md)。故障测试使用 `--fault --family 4` 或 `--fault --family 6`。节点序号从零开始，初选受本地随机密钥影响。

原版二进制 SHA-256 为 `2350e1e1d4e14a1bc72b5aaf1e0020d7b9290946652c0dcd9de8cf5326dd7d58`，候选为 `636dd0bb049e5f2373132b38fd5029ceff37917985fd00803ced9fe34a96ca64`。

## 性能边界

单独执行微基准 `go test ./component/outbound -run '^$' -bench '^BenchmarkSmartGroup$' -benchmem -benchtime=500ms -count=3`。每轮操作包含一次同站点选择和成功反馈。1、12、100 节点的中位数分别为 3.84、7.29、29.50 μs，每次分配约 1848、2728、9362 字节。

一次连续试跑中，原版 IPv4 大流量在 630 次成功后发生 1 次超时。日志未显示该请求到达合成代理，根因未确定。该轮按脚本规则停止，未纳入有效吞吐对比。复测将每种地址族和负载拆成独立命名空间，分别执行 `--nodes 12 --family 4 --workloads small --warmup 1 --seconds 2`，按需替换为 6、large 或 udp。每项只跑一轮，并发 1。原版和候选旧策略均为 min_moving_avg。合成客户端、代理和服务端共享两核，不能据此推断生产网络的稳定损耗。

## 双栈短测数据

复测共 18 项，计入测量窗口的 6567 个请求均交付一次，未见错误、重复交付或缺少代理记录的请求。6 个 Smart 用例退出后均有真实样本，两个大流量用例均有速度基准。完整三组及分位数见[逐项数据](smart-results.csv)。

每格按原版 → Smart 排列。CPU 为每次成功请求的微秒数，RSS 为进程峰值 MiB，吞吐为有效 MiB/s，延迟为毫秒。短请求和 UDP 含 5 ms 请求间隔，吞吐上限受节奏约束。连接延迟仅表示透明接入握手，首响应还包含出站拨号、合成代理和后端往返。

| 负载 | CPU μs | RSS MiB | 吞吐 MiB/s | 连接 p95 | 首响应 p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| IPv4 256 B | 544.2 → 587.7 | 51.0 → 51.7 | 0.038 → 0.038 | 0.143 → 0.138 | 1.611 → 1.582 |
| IPv4 2 MiB | 1014.7 → 1981.1 | 53.7 → 52.3 | 569.707 → 409.958 | 0.121 → 0.181 | 3.482 → 3.840 |
| IPv4 UDP | 725.3 → 640.3 | 60.9 → 58.7 | 0.151 → 0.153 | — | 1.556 → 1.487 |
| IPv6 256 B | 562.2 → 645.4 | 51.2 → 52.9 | 0.038 → 0.037 | 0.140 → 0.133 | 1.712 → 1.577 |
| IPv6 2 MiB | 1350.0 → 1883.4 | 52.1 → 52.1 | 471.666 → 450.211 | 0.200 → 0.202 | 2.445 → 3.648 |
| IPv6 UDP | 648.8 → 698.7 | 59.3 → 61.3 | 0.152 → 0.151 | — | 1.516 → 1.528 |

## 判断和剩余验证

2 MiB 场景最值得复查。IPv4 的 Smart 吞吐比原版低 28.0%，每次成功的 CPU 时间高 95.2%。候选旧策略的吞吐也比原版低 16.0%，短测存在明显波动。IPv6 的 Smart 吞吐低 4.5%，每次成功的 CPU 时间高 39.5%。用户态采样包装可能影响依赖具体 TCP 类型的 splice 快速路径，当前对照不能单独确定原因。内核卸载仍在用户态包装前尝试。

现阶段仅建议继续隔离测试。尚未完成设计中的 810 项长时矩阵、持续 24 小时自然流量观察、真实多路复用协议的重传覆盖率验证、生产等价的 DNS 与国内直连逐规则对照。后续已在隔离 VM 上完成双栈故障、站点限速与配置重载试验。未在真实外网断网或生产机器上操作。未发布二进制或替换生产服务。

## 2026-12-20 Smart Decisions 与顺滑选择优化

在 隔离测试机完成以下 Smart 逻辑增量，配置文件 `<隔离配置>` 保持不变（SHA-256 `<配置摘要>`），其 routing 段落与 22 快照及 22 当前配置一致。

- **Smart Decisions 观测**：新增只读端点 `GET /api/v1/groups/{group_id}/smart-decisions`，返回活跃站点各网络桶的当前成员、首响 EWMA、样本数、失败/慢窗计数和确认状态；固定 512 条内存事件环记录 `connection_failure`、`faster_member`、`slow_transfer`、`site_limited`。站点标签与事件只在内存中，不写入快照；`site_limit` 1–500，`event_limit` 1–512，非 Smart 组返回 `422`。
- **直连 IP 站点身份**：无嗅探域名的连接不再按 `round` 在并列最优节点之间轮询。`control/dial.go` 构造 `ip:<address>` 站点键，引擎按精确目标 IP 做站点记忆（IPv4/IPv6 规范化并去除 IPv4-mapped 与 zone），标签显示目标 IP，TCP 同样参与首 MiB 速度学习；失败与学习只影响该 IP，作为 Surge AS 分组在无 ASN 数据下的保守近似。
- **慢速切换保持**：首 MiB 备用验证确认退化后把站点例外切到备用节点，10 分钟 `preferUntil` 到期后不再自动回到已知慢节点；正常慢窗或故障切换到第三个成员时立即结束速度试用，避免试用覆盖站点新选择。
- **站点记录与学习顺序**：速度验证选中的备用节点现在会创建站点记录并记录样本；每个站点达到 8 条节点记录时改为淘汰最久未活动的非首选/非当前记录，不再随机删除。

验证结果（最终二进制 `dae-smart-final`，SHA-256 `c5d6055a6bb04ab3ff4489bfc60c25ff06ec933a16ad21c3b3636fadc1e007d7`）：

- 全仓 `go test ./... -timeout 180s`、`go vet ./...`、`go test -race ./component/outbound/smart ./component/outbound ./component/nativeapi ./cmd` 全部通过。
- 24 隔离网络真实流量：DNS 在 53/5353 的 TCP/UDP 四组查询均有效；`www.jd.com` 与 `www.bilibili.com` 返回 200 且 uplink 抓到直达目标 IP 的 SYN；`www.gstatic.com/generate_204` 204、`www.youtube.com/generate_204` 204、`api.openai.com/v1/models` 401、`www.cloudflare.com/cdn-cgi/trace` 200；UDP Google STUN IPv4/IPv6 与 Cloudflare IPv4 均 `binding_ok`。直连 `https://1.1.1.1/cdn-cgi/trace` 四次均 200，Smart Decisions 显示同一 `member_id`（`n_f711c2315344`）累计 4 个样本，站点标签为 `1.1.1.1`；Google 服务站点在看板按服务跨域聚合，OpenAI 与 Cloudflare 各自成站。
- 24 合成端到端：`--speed-check degraded --family 4` 前 6 次固定节点 7 后验证切换到节点 8（9 次交付完整）；`--speed-check limited --family 4` 判定站点限速后第 9 次回到原节点；`--fault --family 4` 与 `--fault --family 6` 均 34 次唯一交付、0 重复且既有连接完整；`--outage` 44 次唯一交付、0 重复、20 个站点共享出口、2 次恢复、空闲 UDP 保持冻结。退出后快照未检出明文域名或 IP。
- 24 验证后台已停止测试命名空间与进程，最终二进制保留在 `<隔离验证目录>/bin/dae`，初始版本备份为 `<隔离验证目录>/bin/dae.initial`；验证日志为 `<隔离验证目录>/final-validation.log`，合成结果位于 `<证据目录>/out-speed-degraded4`、`<证据目录>/out-speed-limited4`、`<证据目录>/out-fault4`、`<证据目录>/out-fault6`、`<证据目录>/out-outage`。

### 第二轮：评分平滑、速度状态与转发开销

在首轮基础上继续做评分和热路径优化，最终验证二进制 SHA-256 为 `ecd7fde618408199470c4dcddadf8588db14ea8a9b436f8787429e0d029b5401`。

- **抖动惩罚**：节点每个网络桶记录首响偏差 EWMA，评分加 `0.5 × jitter_ms`，损耗曲线相近时偏好稳定线路；抖动仅对真实响应采样，不改变探测、重传和优先级含义。
- **故障惩罚平滑衰减**：节点全局故障和站点失败惩罚从固定 1 分钟后瞬间清零改为 5 分钟线性衰减；站点失败计数保留窗口同步延长到 5 分钟，硬排除和单次恢复试用仍保持原语义，避免恢复瞬间分数陡跳。
- **速度状态收口**：已确认退化并固定到备用的速度试用，在站点因慢窗/故障切回原节点或第三节点时立即结束，不再覆盖站点的新选择；补充对应单元测试。
- **减少内存占用**：Smart Decisions 事件环改为首次切换时才分配；成员 30 分钟使用计数从 `int64 + [2]uint64` 压为 `uint32 + [2]uint32`（每组每成员减少约一半）。
- **加快转发热路径**：`smartFlow` 增加 `finished`/`sentOnce` 原子快路径，首个响应后 TCP 写和 UDP 收发不再逐包取时钟或争抢流锁；UDP 批量写和端点写路径仅在首次发送前计时；`smartTCPConn.Write` 在首包已记录或响应完成后直接透传底层 `Conn.Write`。

验证结果：

- 全仓 `go test ./... -timeout 180s`、`go vet ./...`、`go test -race`（Smart 相关 outbound/smart/nativeapi/cmd/control 包）通过；24 真实流量与首轮一致（DNS 四组合法、直连 SYN、代理站点 204/401/200、UDP `binding_ok`、IP 1.1.1.1 同一出口 4 样本、OpenAI/Google 服务域聚合）。
- 24 合成端到端 v5 全部通过：`speed-check degraded` 节点 5→11（9 次交付）、`limited` 第 9 次回到原节点、`fault4/6` 各 34 次唯一交付 0 重复、`outage` 44 次唯一交付 0 重复/20 站点共享/2 次恢复/空闲 UDP 冻结。
- 24 同机 12 节点、32 并发、4 秒小请求（unique-ports）对照旧版：每次成功 CPU 从约 254.9 μs 降至 240.0 μs，成功请求数从 4828 提高到 5214；UDP 对照每次成功 CPU 从约 247.4 μs 降至 219.6 μs，成功数从 7388 提高到 8169。结果受双核共享调度影响，仅作为真实 VM 趋势参考。
- 最终二进制保留在 `<隔离验证目录>/bin/dae`，v5 合成结果与日志位于 `<证据目录>/v5-*`，性能对照位于 `<证据目录>/perf2-*`；测试命名空间和 dae 进程已停止，快照复核不含明文域名或 IP。

### 第三轮：重试、速度基线、内存与域名归并

最终验证二进制 SHA-256：`48d622c60565739471f227def370924d85d265e347e38cb9b97a41519106d00b`。

- **首拨加两次备用重试**：Smart TCP 与 UDP 拨号在共享预算内最多尝试三个不同候选（一次首拨加两次备用重试），按失败顺序排除已试节点；只有新候选真正选出后才计入 retries，没有其余候选时保留最后一次拨号错误，不把 `ErrNoAliveDialer` 当根因。普通策略的原有重试语义不变。
- **速度历史稳健性**：24 小时最快基准的单调队列满 64 项时不再整条清空重新预热，而是替换最慢的旧候选并保留最快基准与最近时间，避免持续变慢时丢失历史基线。
- **减少每连接分配**：Smart TCP 连接把 `smartFlow` 内嵌到 `smartTCPConn`，每次连接少一次堆分配和对应 GC 对象；UDP 端点保持独立对象不影响普通流量。
- **补全 Google 国家域名**：按显式国家域名后缀列表归并 Google 服务站点，覆盖更多 `google.<ccTLD>` / `google.com.<ccTLD>`，保持托管平台租户隔离和显式域名表原则。

验证结果：

- 全仓 `go test ./... -timeout 180s`、`go vet ./...`、Smart/Select 相关包 `-race` 全部通过；新增 CPU/内存用例、IP 站点、抖动/故障衰减、速度试用收口、Google 服务域和两组重试测试。
- 24 真实流量：DNS 53/5353 TCP/UDP 四组合法；京东/Bilibili 200 且 `direct_SYN True`；Gstatic 204、YouTube 204、OpenAI 401、Cloudflare 200；Cloudflare UDP 与 Google IPv6 UDP `binding_ok`（Google IPv4 STUN 本轮偶发超时，前两轮通过）；`1.1.1.1` 4 次均 200；Smart Decisions 显示 Google/OpenAI 服务站点与 Cloudflare 独立站点。
- 24 合成 v6 全部通过：`speed-check degraded` 2→3、`limited` 11→5→11（9 次交付完整）、`fault4/6` 各 34 次唯一交付 0 重复、`outage` 44 次唯一交付 0 重复/20 站点共享/2 次恢复/空闲 UDP 冻结。
- 最终二进制已部署在 `<隔离验证目录>/bin/dae`（配置未改动），v6 结果位于 `<证据目录>/v6-*`；测试命名空间与 dae 进程已停止，快照不含明文域名或 IP。

### 配置逻辑与性能优化（2026-12-21）

对 24 的 `<隔离配置>` 做最小化配置优化，保留 22 的完整 routing 逻辑；原文件备份在 `<隔离验证目录>/config.dae.pre-config-opt-20261221`，优化后 SHA-256 为 `<配置摘要>`。

- 增加 `global.check_dns_tcp:"false"`：跳过每个节点每次检查的两次仅记录日志的 TCP DNS advisory 探测，减少探测流量与日志噪声；节点健康判定和 UDP 探测不变。24 启动日志中 `Advisory probe` 从反复出现降为 0。
- 将 `suffix: googleapis.com` 加入 Google 路由规则，与 Smart 服务的 Google 域名归并一致；保持字型域名例外优先级。
- 清理规则中的冗余子域和行尾空白，并统一规则格式（无行为变化）。
- 24 验证：`dae validate` 通过；实际请求确认测试中配置的字体、Google、YouTube、AI 与更新下载域名分流结果保持一致；DNS 53/5353 TCP/UDP 四组、京东/Bilibili 直连 SYN、Gstatic 204、YouTube 204、OpenAI 401、Cloudflare 200 均保持一致；测试进程与命名空间已清理。

### 第四轮：稀疏流量慢窗与切换证据清理

最终验证二进制 SHA-256：`79036b4cc3da7c348cdfdc1f57f57415b6c79dbf187aad4bc7802669a3ee3f41`。

- **稀疏站点退化累计**：站点慢响应不再要求严格连续 3 个 10 秒窗口；窗口变化时若距上次慢样本不超过 5 分钟则继续累计，超过则清零。低流量站点即使每 30–60 秒只有一个请求，3 次慢响应后也能在分数差距满足条件时切换；同一 10 秒窗内仍只计一次，快速响应清零，单个慢响应不会触发切换。
- **切换清理慢证据**：硬切换、软切换和速度验证切换站点时同步清零 `Slow` 与临时 `slowAt`，避免旧节点的慢样本影响新节点。
- **验证**：全仓 `go test ./...`、`go vet ./...`、Smart/Select 相关 `-race` 通过；新增稀疏慢窗和切换重置单测。隔离环境真实流量 DNS 四组、直连 SYN、Gstatic 204、YouTube 204、OpenAI 401、Cloudflare 200、UDP Google IPv4/IPv6 与 Cloudflare `binding_ok` 均通过；启动日志 `Advisory probe` 为 0。
- 24 合成 v7 全部通过：`speed-check degraded` 9→8、`limited` 1→7→1、`fault4/6` 各 34 次唯一交付 0 重复、`outage` 44 次唯一交付 0 重复/20 站点共享/2 次恢复/空闲 UDP 冻结。
- 最终二进制部署于 `<隔离验证目录>/bin/dae`，配置沿用上一轮优化版（SHA-256 `<配置摘要>`）；v7 结果与日志位于 `<证据目录>/v7-*`；测试命名空间、dae 进程、测试脚本与临时 SSH 密钥已清理，快照不含明文域名或 IP。

### 第五至九轮：热路径减锁、分配优化与可靠性惩罚

最终验证二进制 SHA-256：`1d1b193eb8e7ef97aa7607f09875c56fcf0cbfe12f580abfb75c1e76e8a52a3d`。

- **第五轮 · 无锁统计**：`Ticket.Missing` 与 `Ticket.Retry` 原先每条短连接关闭时都要争抢引擎互斥锁，改为固定索引的原子计数；`Stats` 汇总时读取原子值。连接完成和缺测上报不再占用组引擎锁。
- **第六轮 · 原子使用计数**：成员的 30 分钟探测使用统计由 `Mutex + 24B/槽` 改为 `atomic.Uint64` 打包（32 位分钟 + 16 位 TCP/UDP 计数，8B/槽，240B/成员），选择热路径移除逐成员加锁并减少约三分之一成员计数内存。
- **第七轮 · 错峰探测**：8 个 Smart 组的探测周期按组序号均匀错开相位，避免同时触发全部组探测；后续收窄为 24 秒窗口，并将启动首轮也纳入同一错峰窗口；补充相位单测。
- **第八轮 · 选路零多余拷贝**：`SelectSmart` 复用租约和首选常规路径直接返回调用方只读的 `NetworkType`，不再在每次选路复制并逃逸一个 `NetworkType`。微基准从 `176 B/op、2 allocs/op` 降到 `128 B/op、1 allocs/op`，1/12/100 节点约 654/637/689 ns/op（此前约 722–845 ns）。
- **第九轮 · 单次硬失败温和降权**：硬拨号失败在站点记录之外给节点增加 200 ms 的跨站点 flake 惩罚（最多 1000 ms，5 分钟线性衰减，冻结期间不计入），多站点故障仍沿用原 `Failure` 门控；避免一次坏连接完全不影响其他站点选择，同时不把单站点偶发失败升级为全局判定。

24 最终验证（二进制 v8，配置 `<配置摘要>`）：

- 全仓 `go test ./... -timeout 180s`、`go vet ./...`、Smart/Select 相关 `-race` 全部通过。
- 真实流量：DNS 53/5353 TCP/UDP 四组、京东/Bilibili 直连 SYN、Gstatic/YouTube 204、OpenAI 401、UDP Google IPv4/IPv6 与 Cloudflare `binding_ok` 均通过；个别外网请求（Cloudflare/YouTube）在多次运行中有一次超时，重试通过；启动日志 `Advisory probe` 为 0。
- 合成 v8：`speed-check degraded` 11→10、`limited` 2→11→2、`fault4/6` 各 34 次唯一交付 0 重复、`outage` 44 次唯一交付 0 重复/20 站点共享/2 次恢复/空闲 UDP 冻结。
- 24 两轮交替顺序合成对照（12 节点、4 秒、unique-ports、两轮均值；仅作双核共享 VM 趋势）：

| 负载 | 版本 | CPU μs/成功 | 成功数 | 首响 p95 ms |
| --- | --- | ---: | ---: | ---: |
| 小请求 32 并发 | 原版 dae v2.1.3 | 240.6 | 5135 | 19.5 |
| 小请求 32 并发 | 初始 Smart | 259.6 | 4764 | 20.0 |
| 小请求 32 并发 | v7 | 234.9 | 5205 | 19.4 |
| 小请求 32 并发 | v8（最终） | 211.2 | 5722 | 18.7 |
| 2 MiB 单并发 | 原版 dae v2.1.3 | 1029.9 | 645 | 3.11 |
| 2 MiB 单并发 | 初始 Smart | 937.5 | 724 | 2.69 |
| 2 MiB 单并发 | v7 | 858.4 | 779 | 3.04 |
| 2 MiB 单并发 | v8（最终） | 883.3 | 715 | 3.18 |

结论：小请求路径最终版相对原版平均降低约 12% 每成功 CPU、成功数提高约 11%，相对初始 Smart CPU 降低约 19%；2 MiB 路径相比原版 CPU 降低约 14%，与 v7 的差异处于共享 VM 调度噪声范围；RSS 在 59–65 MiB 波动，未观察到稳定的 RSS 显著下降。配置优化保持 `check_dns_tcp:false`、Google `googleapis.com` 归并、字体例外前置和冗余规则清理。v8 证据位于 `<证据目录>/v8-*`、`<证据目录>/cmp-*`、`<证据目录>/cmp2-*`；24 测试环境与临时密钥已清理。

### 第十至十九轮（Round 10–19）：热路径、内存与选择缓存继续优化

最终验证二进制 `dae-smart-v19`，SHA-256 `d7703105de9098b9bb5048c5b79a8ce091f43345f279d3fdeeb2144f80421f95`；24 配置保持优化版 `<配置摘要>`。

- **第十轮 · UDP 时间戳合并与 NAT 超时原子化**：`WriteTo` 共享一次墙钟采样服务 TTL 刷新、静默重建检查、写截止时间 arm 和 Smart 首发送时间；watcher 的收包路径（读循环和 push driver）与批量写 `flush` 也各只取一次时间；`NatTimeout` 改为 `atomic.Int64`，避免每包读锁。`lastSendNano` 仍使用写入后时间以保持静默重建语义。
- **第十一轮 · 探测错峰收窄到共享 dialer 合并窗口内**：周期探测由 5 分钟均匀全域错开改为 24 秒错峰窗口（`smartProbeStaggerWindow=24s`，小于共享 dialer 30 秒合并窗口），启动首轮与后续轮均在同一窗口错开并保持准确 5 分钟节奏，减少共享节点重复探测；补充相位跨度断言。
- **第十二轮 · TCP 重传采样状态内联**：Linux 上直接暴露的 `*net.TCPConn` 初始/结束 `tcp_info` 重传计数由闭包改为 `smartTCPConn` 内联字段，移除每连接采样闭包；保留 `finishOnce` 单次收尾和测试 hook。
- **第十三轮 · Smart UDP 端点合并分配**：`smartUdpEndpoint{endpoint UdpEndpoint; flow smartFlow}` 用一次堆分配同时容纳端点和观察流，非 Smart 端点不分配流；`TestSmartUdpEndpointSingleAllocation` 断言为 1 次分配。此前直接把 `smartFlow` 嵌入 `UdpEndpoint` 会超过内存布局上限，因此保留端点内 `*smartFlow` 指针并采用合并分配。
- **第十四轮 · TCP 首 MiB 无锁快路径与静默定时器复用**：首响应仍在流锁内完成，此后 `firstByteNano/lastReadNano/downloaded` 采用原子字段与 CAS 更新，背压/首 MiB 终结只允许一个胜者；静默截止队列空闲后保留 timer 并在下一批连接 `Reset` 复用，避免每个短连接 burst 重新分配 timer。新增并发 download、关闭后终止记录测试。
- **第十五轮 · Smart 选择缓存快速哈希**：进程内瞬时 `lookupSet` 的 128 位键由两次 keyed `maphash` 生成，替代每次选路一次的 HMAC-SHA256；持久化节点/站点/速度 ID 与快照签名仍使用引擎 HMAC 密钥，快照不包含明文域名或 IP；lookup 条目 digest 从 32B 降至 16B。
- **第十六轮 · UDP 初始回复 peer 环懒分配**：`pendingReplyPeers` 从 `UdpEndpoint` 内嵌数组改为 `atomic.Pointer` 懒分配状态，首次写入仅对需要初始回复保护的直连端点分配，proxy-backed 端点跳过记录；首个回复到达后释放状态。`UdpEndpoint` 大小从 1240B 降至 **968B**（相对原版 1320B 降低 27%），新增懒分配/释放测试。
- **第十七轮 · UDP conn-state tuple 稳态无锁无分配**：`TrackUdpConnStateTuplePair` 先原子读取当前 pair，匹配时直接返回，不再每包加锁、构造两个 `bpfTuplesKey` 或分配快照；pair 变化时才进入互斥区更新 pin/release。新增稳态 `AllocsPerRun=0` 回归测试。
- **第十八轮 · 引擎热统计字段化与 Preview 去重哈希**：选路、首响应和 lease 命中改为引擎锁内固定字段计数，`Stats()` 合并输出，避免每次连接多次 string map 写入/哈希；`Preview` 对每个候选只计算一次节点 ID。
- **第十九轮 · 首读时钟省略与收尾健壮性**：TCP `Read`、`relaySmartTCP` 和 splice 路径在尚无首字节时不采样读前时钟；`smartTCPConn.finish` 兼容 nil observation，避免无观察者连接关闭时空指针 panic，新增回归测试。

验证结果（v19）：

- 全仓 `go test ./... -timeout 180s`、`go vet ./...`、Smart/Select/UDP 相关 `-race` 全部通过。
- 微基准 `BenchmarkSmartGroup/12` 三次为 524.4/506.9/462.8 ns/op（中位约 506.9，112 B/1 alloc；改动前同机单次约 798 ns，v8 文档中位约 637 ns）；`BenchmarkSmartFlowParallel` 约 421–427 ns/op、208 B/2 alloc。
- 24 真实流量：DNS 53/5353 的 TCP/UDP 四组均有效；`www.bilibili.com` / `www.jd.com` 200 且 `direct_SYN True`；Gstatic/YouTube 204、OpenAI 401、Cloudflare 200；`https://1.1.1.1/cdn-cgi/trace` 四次 200；UDP Google IPv4/IPv6 与 Cloudflare 均 `binding_ok`；启动日志 `Advisory probe` 为 0。
- 24 合成 v19 全部通过：`speed-check degraded` 节点 11→4（9 次交付完整）；`limited` 节点 2→10→2（9 次交付）；`fault4` 初始 4→备用 6，`fault6` 初始 10→备用 6，均 34 次唯一交付/0 重复/既有连接完整；`outage` 44 次唯一交付、0 重复、20 站点共享出口、2 次恢复、空闲 UDP 冻结、TCP 冻结约 6.99s。
- 24 三轮轮转对照（12 节点、4 秒、每版本/负载 3 个样本，括号为均值/中位；共享双核 VM 噪声较大）：

| 负载 | 版本 | CPU μs/成功 | 成功数 | 首响 p95 ms | RSS 峰值 MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 小请求 32 并发 | 原版 dae v2.1.3 | 225.7 / 229.7 | 7260 | 18.86 | 60.4 |
| 小请求 32 并发 | 初始 Smart | 208.7 / 200.0 | 7606 | 18.83 | 59.2 |
| 小请求 32 并发 | v8 | 227.4 / 222.5 | 7143 | 19.54 | 62.1 |
| 小请求 32 并发 | v19（最终） | 220.5 / 228.0 | 7315 | 19.00 | 60.0 |
| 2 MiB 单并发 | 原版 dae v2.1.3 | 942.7 / 910.5 | 928 | 2.97 | 56.4 |
| 2 MiB 单并发 | 初始 Smart | 999.2 / 978.3 | 888 | 3.05 | 54.2 |
| 2 MiB 单并发 | v8 | 924.2 / 983.9 | 954 | 3.37 | 56.1 |
| 2 MiB 单并发 | v19（最终） | 938.5 / 924.5 | 934 | 3.31 | 55.5 |
| UDP 单并发 | 原版 dae v2.1.3 | 508.2 / 515.5 | 629 | 1.51 | 72.3 |
| UDP 单并发 | 初始 Smart | 467.7 / 493.9 | 633 | 1.46 | 70.8 |
| UDP 单并发 | v8 | 420.0 / 456.8 | 638 | 1.46 | 73.7 |
| UDP 单并发 | v19（最终） | 479.5 / 488.8 | 631 | 1.51 | 71.9 |

结论：v19 相比 v8 的 RSS 均值在 small/large/UDP 上分别约降低 3.3%/1.6%/2.5%，小请求 CPU/成功均值与 p95 略优，选择与观察热路径的微基准、端点内存占用、UDP tuple 跟踪分配和 Smart UDP 单次分配均有明确结构性收益；端到端吞吐受共享双核 VM 调度影响仍在噪声带内（同版本三轮 CPU 可相差约 20%，复测 v19 UDP 曾测得 392.9μs 对 v8 502.1μs），不据此推断生产网络的稳定吞吐差异。最终 v19 证据位于 `<证据目录>/v19-*`、`<证据目录>/cmp12-*`；最终二进制已部署于 `<隔离验证目录>/bin/dae`，配置原文件备份在 `<隔离验证目录>/config.dae.pre-config-opt-20261221`。

### 第二十至二十四轮（Round 20–24）：Smart 选路性能与逻辑收口

最终验证二进制 `dae-smart-v25`（本轮聚合版本），SHA-256 `63620710b5c5d0d5ee8368126bde7c10760f8929eef9ce2a3bb004d9c9950efb`；24 配置保持 `<配置摘要>`。CPU profile 显示此前 100 节点/大量新站点场景中 `crypto/sha256.Sum256` 及 SHA-NI 占约 42.6% 采样，是选路最大热点。

- **第二十轮 · 新站点 tie-break 快速哈希**：`PickWithScope` 在新站点接近最优候选排名时改用引擎 keyed `maphash.Bytes` 64-bit 排名，替代每个候选一次 `sha256.Sum256(siteID||nodeID)`；持久化节点/站点/速度 HMAC 身份不变，更新排名契约测试。保留 keyed 确定性、均匀分布与无明文；首次新站点候选选择可能与旧 SHA 排名不同，已有站点记录/例外/持久化状态不受影响。
- **第二十一轮 · 域名解析与 lookup 缓存热路径**：`Site()` 对普通 ASCII 小写域名走快速校验路径，跳过 IDNA 二次处理；仅在字符串形似 IP 时调用 `net.ParseIP`，消除普通域名每次新站点解析的 `netip.parseIPv4Fields` 分配。lookup 条目记录 speed 源地址，`siteIDs` 按当前网络桶惰性计算 speed key，UDP 与新站点不再预计算两个无用 HMAC/十六进制 ID（`speedSource` 保存注册域或规范化 IP）。
- **第二十二轮 · 评分时间差守卫**：`node.score` 仅在 site `Fails`、node `Failure`、`flake` 非零时计算 `now.Sub(...)` 和衰减惩罚；健康节点的零惩罚路径不再执行 3 次时间差计算；`average.fresh` 合并为一次 `now.Sub` 比较，保持新鲜窗口语义。
- **第二十三轮 · 探针快照缓存**：新增 `Dialer.AliveAndProbeRef` 一次解析 alive 与不可变 probe 快照指针；`smartMember` 按 8 个 collection index 缓存已处理快照指针，探针未变化时跳过 `SnapshotLastProbe` 复制与时间戳检查；alive 与探针读取合并为一次 collection 查找。
- **第二十四轮 · 故障恢复窗口固定集合**：`recovery` 的节点/站点 map 改为最多 2 个身份的固定 `identitySet2`，保留“连续两个 10 秒窗内不同节点或服务成功”的恢复语义，消除冻结期间每窗口 map 分配与大组故障下的无界增长。

验证结果（v25）：

- 全仓 `go test ./... -timeout 180s`、`go vet ./...`、Smart/Select/UDP 相关 `-race` 全部通过。
- 微基准：`BenchmarkSmartSelectionLatency`（100 节点、8192 站点轮转）从约 **26,775 ns/op、662 B/op、10 allocs/op** 降至 **9,971 / 12,486 ns/op、478–480 B/op、7 allocs/op**（约 2.4× 延迟改善、分配减少 30%）；`BenchmarkSmartGroup/12` 约 496–578 ns/op、112 B/op、1 alloc/op；`BenchmarkSmartRotation/nodes100/sites8192` 约 12.4 µs/op、7 alloc/op。
- 24 真实流量：DNS 53/5353 TCP/UDP 四组、Bilibili/京东直连 `direct_SYN True`、YouTube 204、OpenAI 401、Cloudflare 200、`1.1.1.1` 四次 200、Google IPv4/IPv6 与 Cloudflare UDP `binding_ok` 均通过；Gstatic 本次首轮偶发外网超时（历史同类波动）；启动日志 `Advisory probe` 为 0。
- 24 合成 v25 全部通过：`speed-check degraded` 节点 6→7、`limited` 6→4→6（9 次交付完整）；`fault4` 7→4、`fault6` 0→3，均 34 次唯一交付/0 重复/既有连接完整；`outage` 44 次唯一交付、0 重复、20 站点共享、2 次恢复、空闲 UDP 冻结、TCP 冻结约 6.99s。
- v25 证据位于 `<证据目录>/v25-*`；最终二进制已部署于 `<隔离验证目录>/bin/dae`。

### 第二十五至二十七版：v26 复审 23 项修复与 v27 验证

- **修复范围**：结算改为按节点/网络分桶的时间窗索引（8192 待定约 1.8 ms，不再 O(n²) 持锁扫描事件）；站点逐桶记录候选、确认成员、期限与序号，写盘只用已确认成员重建例外并兼容旧快照；冻结区分静默/硬失败，纯 IP 静默不单独满足跨站阈值，仅回滚窗口增量并保留既有冷却；迟到成功只撤销自身静默临时失败；速度验证核对站点序号与验证代次；共享预算/固定首拨路由/本地资源错误/TCP 写错归因/UDP 旧包时序/过度探测与重复订阅/诊断计数均按复审要求收口。
- **测试**：提交 `8ebea73` 纳入全部新增测试。`go test -race -count=5 ./component/outbound/smart` 通过；Linux 交叉编译后在隔离 `daed` 上 `control.test/cmd.test/component_outbound.test/component_outbound_dialer.test/component_dns.test/component_outbound_smart.test` 各 `-test.count=5` 全包通过，`GOOS=linux go vet` 相关包通过。
- **构建与部署**：VM105 上由 `8ebea73` 源码以 Go 1.27.5 构建 `dae-smart-v27`，SHA-256 `184d4ae7c2ab016f5e927ea1ea07a070149c59152f33cf3c3ae9adf9fead5881`；部署 `/opt/dae/releases/v2.1.3-smart-v27/dae`，原子切换 `/usr/local/bin/dae`；配置 SHA-256 保持 `898f583583c69b1c8fea3069c0c498393bf4e923a71de8ec77daed7e150303a8`，保留 v26（`d13cc769...edde1`）回滚版本。
- **线上 5 轮只读验证**：连续 5 轮均稳定 PID 292166、`NRestarts=0`、datapath `active`、eBPF `healthy`、无冻结、无零样本确认真实性异常、无致命日志；Smart 响应样本 457→463→469→479→484，选择 630→637→651→666→672。验证后清理 VM105 历史源码/构建副本、性能与合成验证目录/日志/旧版本，磁盘占用从 6.5G 降至 3.3G，仅保留 v27、v26 回滚、运行配置与 Smart 状态。

### 第二十八版：v27 复审 P1–P4 修复与 v28 验证

- **修复范围**：慢窗按页面/媒体分别计票并保留样本数、慢比例与 P50/P95 延迟直方图，单个离群慢样本不误触发；失败入账使用有界失败历史与精确成功窗口；补齐 Smart 乐观准入恢复、重复节点代表实例探测与准入同步；测速绑定站点序号/验证代次并取消覆盖时旧试验，候选期限与 context 过期后重选；失败统计按增量历史入账；探针快照带配置哈希/时间戳并忽略旧快照；UDP 目标按网络族归因；移除全局探测去重 map，第九个站点节点淘汰保护已确认成员和例外；状态文件打开加 `O_NONBLOCK` 后校验普通文件，FIFO 不阻塞启动；手动探测与配置健康检查契约对齐，`generate_*` 路径严格校验期望状态码（生产 `https://www.youtube.com/generate_204` 的 403 不再记为有效样本）；sockmap 前缀部分写失败记录已写字节并仅对非本地停止类 peer 错误向 Smart 反馈一次 Failure；增加选择原因计数、慢窗诊断字段与速度事件试验代次观测。
- **配置与状态契约**：复核生产 `/etc/dae/config.dae` 的 `domain++`、`sniffing_timeout:100ms`、`l4proto(udp) && dport(443) -> block`、YouTube_CF `tcp_check_url: https://www.youtube.com/generate_204` 与探测校验逻辑；配置 SHA-256 保持 `898f583583c69b1c8fea3069c0c498393bf4e923a71de8ec77daed7e150303a8`，无需修改配置。状态持久化拒绝符号链接、不安全权限与特殊文件，损坏或不可用时仅在内存运行并保留原文件。
- **测试**：提交 `83e3436` 纳入全部新增回归测试。`go test -race -count=5 ./component/outbound/smart` 通过；v27 原始复现用例与 prior audit 用例各 `-count=3` 通过；Linux 交叉编译后在隔离 `daed` 上分别运行 `control.test`、`cmd.test`、`component_outbound.test`、`component_outbound_dialer.test`、`component_dns.test`、`component_outbound_smart.test` 各 `-test.count=5` 全包通过；`GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go vet ./component/outbound/smart ./component/outbound ./component/outbound/dialer ./component/dns ./cmd ./control ./component/nativeapi` 通过。
- **构建与部署**：VM105 上由 `83e3436` 源码以 Go 1.27.5 重新构建最终 `v2.1.3-smart-v28`（`GOOS=linux GOARCH=amd64 CGO_ENABLED=0`，规范 `GOEXPERIMENT` 与 `-trimpath -s -w`），SHA-256 `f85992785496b7fac2172e8998585254821e1646d074889f6a3ad11447bcc05f`；原子替换 `/opt/dae/releases/v2.1.3-smart-v28/dae`，`/usr/local/bin/dae` 指向该 release；保留 v27（`184d4ae7...fead5881`）和 v26（`d13cc769...0edde1`）回滚版本。
- **线上 5 轮只读验证**：连续 5 轮均 PID 316755、`NRestarts=0`、服务 `active`、版本 `v2.1.3-smart-v28`、datapath `active`、eBPF `healthy`、`dae validate` 通过、8 个 Smart 组详情与 `smart-decisions` 均 200；所有已确认桶均满足非零样本、成员有效、`updated_at` 存在，174 个确认桶无零样本异常；Smart 选择 463→478→493→520→533，响应样本 222→233→241→258→266，探针样本 45；慢窗诊断桶 61→65，选择原因计数 527，事件 2，当前冻结 0，无 panic/fatal/持久化异常日志。此前匿名浏览器 YouTube 受 `LOGIN_REQUIRED`/403 限制，未将其记为代码成功依据；本轮以正常转发流量与只读 API/健康检查为准。
- **清理**：清理 VM105 `/tmp` 源码/二进制/构建缓存与隔离机源码镜像、测试二进制和日志；生产磁盘占用约 3.4G（9%），仅保留 v28、v27、v26 回滚、运行配置、Smart 状态与原有 Go 工具链。

### 第二十九版：v28 复审 P1–P4 修复与 v29 验证

- **修复范围**：媒体响应独立 EWMA 与页面/媒体分离慢窗，单媒体样本延后到窗口结束，媒体慢窗经三窗和 60 秒防抖后由自然媒体请求试用替代节点；冻结回滚同步修正撤销静默后的后续事件基线；站点租约到期后保留未过期冷却/失败惩罚；缓存备用失效按候选跨度只读重选；发布边界递增反馈代次并清理在途事件与速度试验，旧票据不能确认新节点或触发冻结；跨地址族/健康域借用以只读评分，不覆盖健康租约；sockmap 内核队列排空部分写按实际字节记账，有不可恢复丢失时中止而非回退重放；候选/代表索引与首地址覆盖统一，状态目录 64 MiB 预算跨文件加锁校验，速度冷却锚定实际到期时刻，UDP 请求取消不写 2 秒负缓存；复用单列 `selection_reason_reuse`，活跃冻结与空闲等待冻结分别报告 `frozen_active_*`/`frozen_idle_*`。
- **测试**：提交 `c4f73b6` 纳入全部新增回归测试。`go test -race -count=5 ./component/outbound/smart` 通过；v28 外部复审 8 项反例与共享组重载用例各 `-count=3` 通过；Linux 隔离机 `control.test`、`cmd.test`、`component_outbound.test`、`component_outbound_dialer.test`、`component_dns.test`、`component_outbound_smart.test` 各 `-test.count=5` 全包通过，v28 外部复审智能引擎反例 Linux 三轮、共享组重载用例本地三轮及各包内等效回归均通过；`GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go vet` 相关包通过。
- **构建与部署**：VM105 上由 `c4f73b6` 源码以 Go 1.27.5 构建 `v2.1.3-smart-v29`（`GOOS=linux GOARCH=amd64 CGO_ENABLED=0`、规范 `GOEXPERIMENT`、`-trimpath -s -w`），SHA-256 `1320e74565645f353c6949fed80ba053b80f0bc03ee40acbd63b62c8c30be0eb`；原子切换 `/usr/local/bin/dae -> /opt/dae/releases/v2.1.3-smart-v29/dae`；保留 v28（`f85992785496...`）、v27（`184d4ae7...`）与 v26（`d13cc769...`）回滚版本，配置 SHA-256 保持 `898f583583c69b1c8fea3069c0c498393bf4e923a71de8ec77daed7e150303a8`（`domain++`、`sniffing_timeout:100ms`、UDP/443 拦截与 YouTube_CF `generate_204` 校验契约不变，无需配置修改）。
- **线上 5 轮只读验证**：连续 5 轮 PID 351957 稳定、`NRestarts=0`、服务 `active`、版本 `v2.1.3-smart-v29`、datapath `active`、eBPF `healthy`、`dae validate` 通过、8 个 Smart 组详情与 `smart-decisions` 均 200 且选择原因计数与选择数守恒（125→146→163→187→199）；响应样本 81→97→108→131→138，探针样本 31→31→31→43→43，慢窗诊断桶 25→30→33→38→38，确认桶无零样本异常，活跃/空闲冻结 0，无 panic/fatal/持久化异常日志。匿名 YouTube 登录/403 边界未作为通过依据，以正常转发流量与只读 API/健康检查为准。
- **清理**：清理 VM105 `/tmp` 源码/二进制/构建缓存与隔离机源码镜像、测试二进制和日志；生产磁盘占用 3.4G（10%），仅保留 v29、v28、v27、v26 回滚、运行配置、Smart 状态与原有 Go 工具链。

### 第三十版：v29 复审 F1–F4 与 T1–T3 修复及隔离验收

- **修复范围**：`d91756e` 修复重载代次速度反馈：`Transfer` 在持锁后、任何计数与状态修改前核验代次，区分有效首响应与撤销待定失败，重载清除未完成慢样本序列并保留已确认速度历史；`5ce2f62` 将慢窗改为窗口结束按最终票数结算一次并提交连续慢窗，窗内只累计暂时票数，消除回包顺序依赖与窗内提前切换；`83e3f19` 给租约复用提示记录页面/媒体类别，跨类别回到完整评分并保持共享服务首选；`0ed1ac1` 将 24 小时速度单调队列容量溢出改为整条显式冷重启、清除在途状态并递增 `speed_history_resets`，`7cc651c` 补齐验收脚本健康探测过滤与单变体汇总判定。`5996e35` 更新 `scripts/smart-bench`：`outage.py` 分阶段校验 TCP 活跃冻结、UDP 空闲冻结、TCP 恢复、首笔 UDP 活动与双窗 UDP 恢复、活动/空闲互斥、冻结毫秒守恒及 20/20 共享出口；`synthetic.py`/`report.py` 写入全量客户端 ID 流、HTTP `X-Request-Id` 响应关联与内容校验、全时段直方图和逐秒成功计数，严格核对客户端/代理/后端 ID 多重集并拒绝缺项、重复、多余、坏行、跨窗及坏长度；`run.sh` 预生成清单并按六种排列均衡轮换，`report.py summary` 强制核对 1944/实际清单、失败行与配对。
- **本地验证**：macOS arm64 Go 1.27.5，`go test -race -count=20 ./component/outbound/smart` 通过（28.1s），`go test -race -run '^TestReview29' -count=100` 通过（13.1s）；smart vet 通过；`GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go vet` 7 个相关包通过且诊断日志为空。报告附件中 F1–F4 四个反例在修复后 `-race -count=10` 全部通过，T2 错配夹具被拒绝；附件 T1 旧三状态夹具不适配已扩展的五阶段脚本，改由工具自测与真实隔离验收覆盖。`selftest.py` 覆盖协议回环、T1 分阶段模拟、18 类好/坏证据、直方图与清单汇总并全部通过。
- **Linux 隔离机验证**：Debian 13、内核 6.12.117、2 核 4 GiB。6 个核心包（control、cmd、component/outbound、component/outbound/dialer、component/dns、component/outbound/smart）各 `-test.count=5` 全通过；其中 cmd、outbound、dialer、dns、smart 各 `-test.count=20` 通过，control 20 轮出现既有无关用例 `TestHandlePkt_ProxyBackedSoftReadLoopExitRedialsFreshEndpoint` 失败并因 `TestDnsTruncationSummaryIsSilentUntilSomethingHappens` 超时未完成 20 轮，control 5 轮已通过。
- **功能与工具验收**：以 Go 1.27.5 `GOOS=linux GOARCH=amd64 CGO_ENABLED=0`、规范 `GOEXPERIMENT=newinliner,simd,heapminimum512kib,randomizedheapbase64`、`-trimpath -s -w` 构建候选 `v2.1.3-smart-v30`（SHA-256 `b85f31dca46b83e8319d7197c0f20e3bc31af67c92fad1d98ea39fb90aa024d9`）。隔离机 `--outage` 通过：44 TCP + 4 UDP 唯一交付 0 重复，40 静默/40 冻结响应，TCP 恢复 2、UDP 恢复 2，共享出口 20/20，快照样本按桶 `[2,2,1,1]`；`--speed-check degraded` 节点 7→4 且 9 次完整交付，`limited` 节点 0→1→0；`--fault --family 4` 34 次唯一交付且初始 3→0，`--family 6` 34 次唯一交付且初始 0→5，原有长连接完成；`--routing --family 4` 与 `6` DNS/直连/重载保持出口且长流完整；三变体 `small,udp` 烟测 6/6 通过、单变体清单汇总通过，直方图计数、全量 ID 多重集与内容校验均生效。
- **未验与边界（隔离验收阶段）**：严格 G1 全包 Linux 竞态 20 轮在本阶段尚未完成（当时 Linux 为 CGO_ENABLED=0 非竞态测试二进制，仅本地 smart race 20 轮）；1944 次完整性能矩阵（约 81 小时）、72 小时连续运行、UDP STUN 单侧 95% 置信下界 ≥99%、YouTube 登录态实播、连续 3 次回滚演练及生产长稳未执行。该阶段未修改生产 VM105 上的 v29 二进制、配置或状态；后续部署见下一节。
- **清理**：移除本地 `.review29-bin`、`.report-extract`、临时构建物；移除隔离机 `/tmp/review29-*`、`/Users/demonhugo/Documents/Codex/dae-smart` 镜像、验证日志、临时锁及网络命名空间，确认无残留进程或测试 cgroup；保留用户提供的 `reports/` 证据目录。

### 第三十版复核 · 控制面竞态、计时、查询成本与严格压力补验（2026-12-26）

- **控制面与单调时钟**：`5c2ba71` 将首字节、首 MiB 与背压间隔改为相对进程起点的 `time.Sub` 单调读数；修复 `TestHandlePkt_ProxyBackedSoftReadLoopExitRedialsFreshEndpoint` 在读循环 retire 前发下一条包的同步竞态，并将修改包级回复释放 seam 的 `TestSenderStopRecycleDoesNotDoubleRelease` 放入独立子进程，消除 20 轮压力下与异步读循环的数据竞争。
- **查询成本与压力回归**：`4d53ce0` 沿最近访问链表按 `(Used 降序, SiteID 升序)` 选前 `siteLimit` 项，只为最终限额复制桶视图，完整保留同时间并列排序；报告 4096 站点 `Decisions(-1,1,1)` 基准由约 `4.0 ms / 2.33 MiB` 降至 `0.21–0.34 ms / 624 B`。smart 覆盖率升至 `90.9%`。新增时钟/64 项速度容量/4096 站点/8192 节点相邻边界、1000 并发租约 100 轮及 100 种子×10,000 事件随机状态模型（只读预览/借用、旧代回调、保存恢复），后两项以 `-race` 运行全部通过（模型共 100 万事件）。
- **原生 Linux 严格回归**：隔离机 Debian 13 内核 6.12.117 安装原生 Go 1.27.5，`smart`、`outbound`、`dialer`、`dns`、`cmd`、`nativeapi`、`control` 7 包 `-race -count=20` 全部通过（control 1375.8s）；全仓 `go vet ./...`、真实 eBPF `go test ./...`（115s）与 `go test -tags dae_stub_ebpf ./...`（156s）全部通过。首轮 control 20 轮暴露出上述两个既有测试竞态，保留为第一轮失败记录，修复后重跑整包通过。
- **100 万唯一交付**：`1e84056` 新增 `--reuse-udp`（每工作线程复用 UDP 套接字、每数据报唯一 ID 并全量核对），`6eb60f6` 流式解析百万行日志。隔离机对最终候选 `v2.1.3-smart-v30`（SHA-256 `cd9e632ab7baabcdaff0e8f0ea7062bf3d7a3c64b5202d4ad5e0c996c095bc29`，含时钟与查询改动）执行 12 节点、256 并发、IPv4、UDP 180 秒：**1,165,311 次成功交付、0 错误、0 重复**，客户端 ID 流、代理应用层与后端 ID 多重集完全一致，`samples_truncated=true` 时仍由完整 ID 流与全时段直方图通过严格验收。默认每请求新建 UDP 关联的首轮 7 分钟压测出现 21,584 次 `resource temporarily unavailable` 超时，定位为模拟节点临时端口/FD 耗尽的测试拓扑限制，非重复或重放；该轮失败记录保留在本节说明中。
- **最终候选功能复核**：以 `cd9e632...` 复跑 `--outage`（44 TCP + 4 UDP、0 重复、20/20 共享出口、`[2,2,1,1]` 快照样本）、`speed-check degraded`（10→9、9 次完整交付）、`limited`（8→9→8）、`fault4`（2→10、34 次唯一交付、长流完整）、`fault6`（5→8、34 次唯一交付、长流完整）、`routing4/6`（DNS/直连/热重载出口保持、长流完整）与 `candidate-smart` 的 `small,udp` 烟测 2/2 均通过。
- **仍未完成的长时/外部门槛**：1944 次完整性能矩阵（约 81 小时）、72 小时连续稳定与资源曲线、真实 YouTube 登录态播放对照、连续 3 天真实 UDP STUN 成功率单侧 95% 下界 ≥99%、连续 3 次隔离回滚演练尚未执行。该补验结束时尚未部署，生产 VM105 仍运行 v29；上述长时项需按既有隔离与留档规范另行安排完整区组，不能据此签署全面定版。

### 第三十版部署与线上验证（2026-12-26）

- **生产构建**：VM105（Debian，Go 1.27.5）由本地 `feature/smart` HEAD `5e49f57` 的干净源码归档构建 `v2.1.3-smart-v30`（`GOOS=linux GOARCH=amd64 CGO_ENABLED=0`、`GOEXPERIMENT=newinliner,simd,heapminimum512kib,randomizedheapbase64`、`-trimpath -s -w`、`-X github.com/daeuniverse/dae/cmd.Version=v2.1.3-smart-v30`、`-X github.com/daeuniverse/dae/common/consts.MaxMatchSetLen_=1024`），SHA-256 `f3071e6db1ea42ada56276860d21bec8a83e952a3c80df62eabdafe779546547`；构建后先对现网配置运行 `dae validate` 通过。
- **原子部署**：安装至 `/opt/dae/releases/v2.1.3-smart-v30/dae`，通过临时链接与 `mv -Tf` 原子切换 `/usr/local/bin/dae`，重启后服务 `active`、PID `401576`、`NRestarts=0`；配置 SHA-256 保持 `898f583583c69b1c8fea3069c0c498393bf4e923a71de8ec77daed7e150303a8`，配置内容与 Smart 状态格式未修改。
- **线上 5 轮只读验证**：5 轮均稳定 PID `401576`、`NRestarts=0`、服务/数据面 `active`、eBPF `healthy`、版本 `v2.1.3-smart-v30`、`dae validate` 通过；8 个 Smart 组与 `smart-decisions` 响应正常，确认桶 152→160 均有有效成员、非零样本与 `updated_at`；选择数 67→164、选择原因计数 164 与选择数守恒、响应样本 41→105、探针样本 28→52、慢窗诊断桶 17→36、事件 0、活跃/空闲冻结 0；无 panic/fatal/持久化异常日志、无配置密钥泄漏。
- **清理与回滚**：删除 VM105 `/tmp` 下源码/归档/构建缓存/验证脚本及旧版本 v26、v27、v28；保留 v30 与唯一回滚版本 v29（`1320e745...30be0eb`）。生产根盘占用约 3.4 GiB（9%），Smart 状态文件与密钥保留并持续更新；本地临时 SSH/上传/校验脚本与源码归档同步删除。
- **边界**：严格长时/外部门槛（1944 次性能矩阵、72 小时连续稳定、连续 3 天真实 UDP STUN 下界 ≥99%、YouTube 登录态实播、连续 3 次隔离回滚演练）仍未执行，本次部署不据此宣称全面定版。
