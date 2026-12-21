# dae

<img src="https://github.com/daeuniverse/dae/blob/main/logo.png" border="0" width="25%">

<p align="left">
    <img src="https://github.com/daeuniverse/dae/actions/workflows/build.yml/badge.svg" alt="Build"/>
    <img src="https://custom-icon-badges.herokuapp.com/github/license/daeuniverse/dae?logo=law&color=orange" alt="License"/>
    <img src="https://custom-icon-badges.herokuapp.com/github/v/release/daeuniverse/dae?logo=rocket" alt="version">
    <img src="https://custom-icon-badges.herokuapp.com/github/issues-pr-closed/daeuniverse/dae?color=purple&logo=git-pull-request&logoColor=white"/>
    <img src="https://custom-icon-badges.herokuapp.com/github/last-commit/daeuniverse/dae?logo=history&logoColor=white" alt="lastcommit"/>
</p>

**_dae_**, means big goose(大鹅/大鵝 in Chinese), is a high-performance transparent proxy solution with API support.

To enhance traffic split performance as much as possible, dae employs the transparent proxy and traffic split suite within the Linux kernel using eBPF. As a result, dae can enable direct traffic to bypass the proxy application's forwarding, facilitating genuine direct traffic passage. Through this remarkable feat, there is minimal performance loss and negligible additional resource consumption for direct traffic.

The optional `api.direct_stats` observer is disabled by default and adds per-packet kernel work when enabled. See the [API development notes](./docs/en/development/api.md#overhead) for measurements and details.

As a successor of [v2rayA](https://github.com/v2rayA/v2rayA), dae abandoned v2ray-core to meet the needs of users more freely.

## Smart 策略分支说明

本仓库基于 dae v2.1.3，新增原生 `smart` 策略组，按站点 / 注册域与网络桶持续学习并选择出口，适合需要多节点自动择优、故障切换和速度学习的场景。

### 核心能力

- 支持 `policy: smart`；可按服务（Google、Microsoft、OpenAI 等）共享站点首选，TCP4 / TCP6 / UDP4 / UDP6 分桶独立评分。
- 结合真实首响应延迟、重传率、失败惩罚、优先级和首 MiB 速度学习进行选路；普通健康探测与真实流量样本分离。
- 保留现有出站过滤、DNS、路由、eBPF 卸载和已建立连接；切换只影响后续连接，不重放已写入应用的数据。
- 提供全局故障保护、探测错峰调度、本地状态快照与恢复、只读 Smart 决策观测和运行时成员覆盖。
- 新增配套的单元测试、竞态测试和隔离基准脚本。

### 配置示例

```dae
group {
    Smart {
        filter: subtag(MySubscription)
        policy: smart

        # 可选：按节点名称正则设置成本乘数，越小越优先；首个命中生效
        smart_priority: "Premium:0.9;Backup:1.3"

        # 可选：名称匹配该正则的成员不参与新连接选择
        smart_disabled: "^Maintenance-"

        # 可选：为该组指定独立的健康探测地址
        tcp_check_url: "https://www.youtube.com/generate_204"
    }
}
```

配置说明：

- `policy: smart`：启用 Smart 选路；旧版 dae 二进制不会接受该策略。
- `smart_priority`：分号分隔的 `名称正则:正数乘数` 列表，默认乘数为 1，越小越优；非法正则、空条目或非正数会在校验时报错。
- `smart_disabled`：Go 正则匹配的成员不参与新选择；修改后通过配置重载生效。
- `tcp_check_url`、`tcp_check_http_method`、`udp_check_dns`：可选组级探测覆盖，未设置时沿用 `global` 配置；Smart 组按 5 分钟周期调度探测，不使用 `check_tolerance`。
- Smart 通常结合路由规则按服务分流，例如将视频、AI、下载与通用代理分配到不同组；建议先用 `dae validate -c /etc/dae/config.dae` 校验。
- 运行状态默认保存在 `/var/lib/dae/smart`（目录 `0700`、文件 `0600`）；快照只保存经本地密钥哈希的标识和学习数据，不保存原始订阅链接、域名、凭据或源 IP。
- 运行时可通过组覆盖接口临时固定 / 清除成员，该覆盖仅保存在内存中，重载或重启后按配置自动选择恢复。
- 观测接口：`GET /api/v1/groups/{group_id}/smart-decisions` 查看站点当前出口与切换事件；组详情中的 `runtime.smart` 提供样本、重试、缺测和故障计数；`PUT/DELETE /api/v1/groups/{group_id}/selection` 可临时指定或清除成员。

> 部署前请只提交代码与脱敏文档，不要将 `config.dae`、订阅文件（`.sub`）、运行快照、密钥或含真实节点与内网信息的日志加入仓库。

更多实现与验证资料：

- [Smart 设计与边界](docs/zh/development/smart-design.md)
- [调用链审查](docs/zh/development/smart-audit.md)
- [验证记录](docs/zh/development/smart-validation.md)
- [隔离基准脚本](scripts/smart-bench/README.md)

## Features

- [x] Implement `Real Direct` traffic split (need ipforward on) to achieve [high performance](https://docs.google.com/spreadsheets/d/1UaWU6nNho7edBNjNqC8dfGXLlW0-cm84MM7sH6Gp7UE/edit?usp=sharing).
- [x] Support to split traffic by process name in local host.
- [x] Support to split traffic by MAC address in LAN.
- [x] Support to split traffic with invert match rules.
- [x] Support to automatically switch nodes according to policy. That is to say, support to automatically test independent TCP/UDP/IPv4/IPv6 latencies, and then use the best nodes for corresponding traffic according to user-defined policy.
- [x] Support advanced DNS resolution process.
- [x] Support full-cone NAT for shadowsocks, trojan(-go) and socks5 (no test).
- [x] Support various trending proxy protocols, seen in [proxy-protocols.md](./docs/en/proxy-protocols.md).

## Getting Started

Please refer to [Quick Start Guide](./docs/en/README.md) to start using `dae` right away!

## Notes

1. If you setup dae and also a shadowsocks server (or any UDP servers) on the same machine in public network, such as a VPS, don't forget to add `l4proto(udp) && sport(your server ports) -> must_direct` rule for your UDP server port. Because states of UDP are hard to maintain, all outgoing UDP packets will potentially be proxied (depends on your routing), including traffic to your client. This behaviour is not what we want to see. `must_direct` makes all traffic from this port including DNS traffic direct.
1. If users in mainland China find that the first screen time is very long when they visit some domestic websites for the first time, please check whether you use foreign DNS to handle some domestic domain in DNS routing. Sometimes this is hard to spot. For example, `ocsp.digicert.cn` is included in `geosite:geolocation-!cn` unexpectedly, which will cause some tls handshakes to take a long time. Be careful to use such domain sets in DNS routing.

## How it works

See [How it works](./docs/en/how-it-works.md).

## TODO

- [ ] Automatically check dns upstream and source loop (whether upstream is also a client of us) and remind the user to add sip rule.
- [ ] MACv2 extension extraction.
- [ ] Log to userspace.
- [ ] Protocol-oriented node features detecting (or filter), such as full-cone (especially VMess and VLESS).
- [ ] Add quick-start guide
- [ ] ...

## Contributors

Special thanks goes to all [contributors](https://github.com/daeuniverse/dae/graphs/contributors). If you would like to contribute, please see the [instructions](./docs/en/development/contribute.md). Also, it is recommended following the [commit-msg-guide](./docs/en/development/commit-msg-guide.md).

## License

[AGPL-3.0 (C) daeuniverse](https://github.com/daeuniverse/dae/blob/main/LICENSE)

## Stargazers over time

[![Stargazers over time](https://starchart.cc/daeuniverse/dae.svg)](https://starchart.cc/daeuniverse/dae)
