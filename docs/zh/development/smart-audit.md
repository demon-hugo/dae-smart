# dae Smart 开发前审查

2026-12-16，基线为 [v2.1.3](https://github.com/daeuniverse/dae/releases/tag/v2.1.3)（官方 releases/latest，2026-11-21 发布），提交 `0d85246c7aec30ca02bf82fcae213587f162de5c`。以下行号均相对该提交。根目录 LICENSE 为 AGPL v3，Go 源文件标注 AGPL-3.0-only。go.mod 要求 Go 1.27.0，代理库声明为 daeuniverse/outbound 的 896954f65c52，实际由 replace 指向 olicesx/outbound 的 cc86ced2e683。仅参考 [Surge 公开手册](https://manual.nssurge.com/policy-groups/smart.html) 和 [发布记录](https://nssurge.com/support/mac/release-notes)，不使用私有实现。

## 已核实的路径

- 建组。control/control_plane.go:685–727 依次调用 NewDialerSelectionPolicyFromGroupParam、FilterAndAnnotate、NewDialerGroup。direct 和 block 在 658–664 单独创建。component/outbound/dialer_selection_policy.go 仅支持 random、fixed、select 和三种 min 系列。
- 选择。control/dial.go:107–241 的 chooseProxyDialer 处理路由、域名、地址族、目标和排除项，进入 component/outbound/dialer_group.go:681 的 SelectWithExclusionResult → _select。后者没有站点参数。自动策略先查 pinnedIndex，再从分网络的 aliveDialerSets 选择。请求网络、准入网络、实际目标可能不同。cmd/nativeapi_groups.go:472–558 已有按协议或同时设置、清除覆盖的入口。
- TCP。control/tcp.go 的 handleConn → handleConnWithRoutingResultOwned → routeDial → chooseProxyDialer → Dialer.DialContext。control/dial.go:242–289 最多拨两次，首轮特定错误触发 ReportUnavailableForced，未显式排除首个节点。拨号成功才进入转发。control/tcp.go:314–338 先尝试 tryOffloadTCPRelay，失败回退 relayEstablishedTCPFlow → relayCore → copyEngine.Copy。Linux 卸载在 control/tcp_offload_linux.go:136–181 有预排空及结束汇总计数，不能直接用结束时间推算首字节或首 MiB。
- UDP。control/udp.go 的 handlePktWithPrefetch → handlePktOwned，复用端点与新建路径分离。新建时 control/udp_endpoint_pool.go:641 起 createEndpointLocked → GetDialOption → chooseProxyDialer → DialContext，存在拨号重试。发包走 WriteTo 或批处理。control/udp.go:1202–1244 在写错误后可重建并重试当前包，未保留写入长度。回包经 control/udp_endpoint_reply.go:359 的 ue.handler 进入 control/udp.go:1073 的 Handler。SentReporter 只证明发送，不能当作首回包。
- 被动健康。control/udp_lifecycle.go:97–119 调用 ReportAvailableTraffic、ReportUnavailable、ReportUnavailableTransactional、ReportUnavailableForced。component/outbound/dialer/connectivity_check.go:1398 起实现这些入口。健康、主动测试延迟与站点实际体验属于不同信号。DNS 的独立拨号和健康上报还见 control/control_plane.go:1363。

## 需覆盖的修改面与验证风险

| 范围 | 审查结论 |
| --- | --- |
| common/consts/dialer.go、config、component/outbound、cmd/nativeapi_* | 策略枚举、解析、健康集合构建、覆盖、状态展示均有策略分支。保留无站点调用者和旧 API。 |
| control/dial.go、tcp.go、tcp_relay_core.go、tcp_offload_linux.go | 区分拨号失败、已写入、首响应、连接结束。卸载和多路复用缺少可归因样本时需明确缺测。 |
| control/udp*.go | 核查首次发送、批发送、端点复用、异步回包、超时及写错误后的重复提交。 |
| control/control_plane.go、dialer_group.go | 重载后旧流仍可存活。验证旧代回调、新代选择和持久化并发，不按节点下标继承。 |

公开行为包括时间加权首响应、约每 1% 重传加 50 ms、正数优先级乘数、约一小时站点记忆、Google/Microsoft/OpenAI 跨域关联及托管平台租户隔离。慢传输按 TCP 站点过去一天最快记录和备用路径比较。项目明确采用 1 MiB。EWMA 半衰期、切换阈值、故障仲裁和样本门槛均需独立设计。本文为静态审查，未运行或替换任何 dae 实例。

## 探测调度补充审查

- control/control_plane.go:703–716 对覆盖检测参数的组克隆 Dialer，其他组可共享同一实例。control/control_plane_dialtarget.go:24 的 ActivateCheck 跳过未引用组。component/outbound/dialer/connectivity_check.go:597 的激活锁保证单实例只启动一次，aliveBackground 同时消费周期、全量通知、TCP 和 DNS UDP 专项通知。仅把 CheckInterval 改为 5 分钟仍会逐个测试所有成员，无法满足分批要求。
- cmd/nativeapi_probes.go 的 probeMembers 已支持按组枚举。validateProbeFanout 和 executeProbe 均限制单任务结果数。component/nativeapi/provider.go:145 的上限为 512，双协议双栈每节点占 4 项。手动全测需要按上限拆批，保留原 API 限流与错误语义。runProbeMember 的 HealthUpdated 为 false，不能假定手动探测自动刷新健康集合。
- cmd/nativeapi_groups.go:110 的 nodeIDOf 优先使用节点链接的 SHA-256 摘要。学习文件须单独用本机密钥派生标识，不落盘原始链接、站点或密钥材料。

## 首轮已确认的设计约束

同组同服务优先共用出口，四类网络独立评分。Smart 每 5 分钟分批探测，不沿用普通组周期。应用数据一经发送不得重放。默认本地持久化带密钥哈希的站点和节点标识，仅暴露聚合指标。在用户指定的 Linux 测试机进行隔离验收。
