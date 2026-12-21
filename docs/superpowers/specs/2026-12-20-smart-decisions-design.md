# Smart Decisions 可观测性（短设计）

日期：2026-12-20
范围：先补齐 Smart 的决策观测，不改动现有选路算法与持久化快照。

## 意图

当前 Smart 只暴露聚合计数（`runtime.smart`），无法看清某个站点当前走哪个节点、最近首响如何、为什么切换。目标是对齐 Surge Smart 3.0 的 Smart Decisions 视图，为后续线路质量优化和 22/24 对照实验提供可验证的数据。

## 目标

- 每个活跃站点按 `tcp4` / `tcp6` / `udp4` / `udp6` 展示当前选中成员、首响 EWMA、样本数、更新时间、站点失败次数与慢窗计数。
- 记录有界切换事件，包含时间、站点、网络桶、原成员、新成员、原因与关键数值。
- 通过只读原生 API 查询：`GET /api/v1/groups/{group_id}/smart-decisions?site_limit=&event_limit=`。
- 热路径只在实际发生切换时记录；查询在组锁内复制小快照，不引入后台 goroutine。

## 非目标

- 不做前端页面、不做 CLI 子命令、不做持久化。
- 不改变选路、评分、重试或探测逻辑。
- 不在本轮加入直连 IP / ASN 归组。

## 约束与隐私

- 决策记录与站点标签只在内存中保存，不写入 `/var/lib/dae/smart` 快照，不影响现有快照格式与完整性校验。
- 事件环形缓冲固定 512 条；站点快照最多 4096 条，受 `site_limit` 限制。
- 站点标签（域名或 Google/Microsoft/OpenAI 服务名）仅在内存中作为诊断展示；持久化键与快照仍只保存带密钥哈希。若用户要求更严格匿名，可只返回 `site_id`。
- 新端点只读，沿用现有 native API 认证/限流/错误语义；非 Smart 组返回 `422 unsupported_value`，未知组返回 `404`。

## 方案

### 1. Engine（`component/outbound/smart`）

- `Engine` 增加固定容量事件环：`Decision{At, SiteID, SiteLabel, Bucket, FromNode, ToNode, Reason, LatencyMs, BestMs, SlowWindows, Failures}`。
- 站点结构增加非导出字段 `label string`，在 `lookupHost` 解析 `Site(domain)` 时更新；服务域显示友好名称（Google/Microsoft/OpenAI），普通站点显示注册域。非导出字段不进入快照。
- 事件产生点：
  - 硬切换（首选失效、排除重试、`Fails>=2` 不可用）：`connection_failure`；
  - 连续慢窗触发软切换：`faster_member`，带 `slow_windows` 与新旧分数/首响；
  - 速度验证确认退化并切到备用：`slow_transfer`，每个 speed revision 只记一次；
  - 两边同慢判定为站点限速：`site_limited`。
  - 首次选择、租约复用、只读预览不记事件，避免噪声。
- 新增 `Engine.Decisions(bucket, siteLimit, eventLimit)` 在锁内返回快照：站点按最近使用倒序；每桶取 `selected(bucket)`、对应站点记录的 `Real.Value/Count/At`、`Fails`、`Slow`、`Confirmed`；事件最新在前。
- `Average` 不新增持久化字段；首响数值直接使用现有站点记录 EWMA。

### 2. Group 映射（`component/outbound`）

- `DialerGroup.SmartDecisions(...)` 调用引擎快照，把引擎节点哈希映射回组内成员下标，供 `cmd/nativeapi_groups.go` 转成现有 `n_...` 成员 ID。
- 非 Smart 组返回空或错误，由 API 层统一处理。

### 3. Native API（`component/nativeapi` + `cmd`）

- 新增可选 provider 接口 `GroupSmartDecisionsProvider`，避免影响现有 `GroupProvider` 测试替身。
- 路由：`/api/v1/groups/{group_id}/smart-decisions`，仅 `GET`/`HEAD`。
- 查询参数：`site_limit`（1–500，默认 100）、`event_limit`（1–512，默认 100）；非法参数 `400 invalid_request`。
- 响应 JSON 形态：

```json
{
  "observed_at": "2026-12-20T10:00:00Z",
  "sites": [{
    "site_id": "a1b2c3d4e5f6",
    "site": "example.com",
    "used_at": "2026-12-20T09:59:59Z",
    "tcp4": {
      "member_id": "n_...",
      "average_response_ms": 42.3,
      "samples": 12,
      "updated_at": "2026-12-20T09:59:50Z",
      "failures": 0,
      "slow_windows": 0,
      "confirmed": true
    }
  }],
  "events": [{
    "at": "2026-12-20T09:58:00Z",
    "site_id": "a1b2c3d4e5f6",
    "site": "example.com",
    "bucket": "tcp4",
    "from_member_id": "n_aaa",
    "to_member_id": "n_bbb",
    "reason": "faster_member",
    "slow_windows": 3,
    "best_ms": 80.0
  }]
}
```

- `site_id` 为站点 HMAC 标识的短前缀（12 hex），跨重启在持久化可用时稳定。
- 同步更新 `docs/zh/development/api.md` 的端点说明与 `component/nativeapi/logging.go` 的路由归一化。

## 验证

- `smart` 包单测：各原因事件触发、事件环上限与覆盖、站点快照排序/限制、非导出标签不进入快照。
- `outbound` / `cmd` / `nativeapi` 测试：节点哈希到成员 ID 映射、端点参数校验、未知组与普通策略错误。
- 运行 `go test ./component/outbound/smart ./component/outbound ./component/nativeapi ./cmd` 及 `go vet ./...`。
- 后续在 24 上通过 curl 查询实际站点决策，作为评分与慢速切换优化的基线。
