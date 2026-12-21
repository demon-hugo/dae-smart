# Smart Decisions 可观测性 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 为 Smart 组增加内存级站点决策快照与切换事件环，并通过只读 native API 暴露，用于验证线路选择质量。

**Architecture:** `component/outbound/smart` 在 `Engine` 内维护非持久化站点标签、固定 512 条事件环，并在 `PickWithScope` / `Transfer` 的切换点记录事件；`DialerGroup.SmartDecisions` 将引擎节点哈希映射回成员下标；`cmd` 投影为 `n_...` 成员 ID，经新增可选 provider 接口由 `/api/v1/groups/{group_id}/smart-decisions` 返回。

**Tech Stack:** Go 1.27、现有 nativeapi HTTP 框架、encoding/json、标准 testing + testify。

**Spec:** `docs/superpowers/specs/2026-12-20-smart-decisions-design.md`

## Global Constraints

- 不影响现有选路/评分/重试/探测逻辑；首次选择、租约复用、Preview 不记事件。
- 决策记录与站点标签只在内存中，不写入快照；快照格式与既有隐私约束不变。
- `site_limit` 1–500 默认 100；`event_limit` 1–512 默认 100；非法参数 `400 invalid_request`。
- 非 Smart 组返回 `422 unsupported_value`；未知组 `404 resource_not_found`；仅 GET/HEAD。
- 事件环固定 512 条；时间输出 RFC3339Nano UTC。

## Review Focus

- 并发选择与反馈时事件录制必须在 `e.mu` 内，不能出现数据竞争或泄漏指针。
- 站点快照在站点被淘汰/复用容器后不能读到串号数据。
- 节点 HMAC ID 到 `n_` 成员 ID 映射必须与 `groupMembers` 一致（同链接去重）。
- 非 Smart 组/未知组/非法 query 的错误码与已有 API 风格一致。
- 不把域名或站点标签写入持久化文件。

---

### Task 1: Engine 决策事件与站点快照

**Files:**
- Modify: `component/outbound/smart/engine.go`
- Modify: `component/outbound/smart/speed.go`
- Modify: `component/outbound/smart/engine_test.go`

**Interfaces:**
- Produces: `type Decision struct`, `type SiteView struct`, `type BucketView struct`, `type DecisionSnapshot struct`
- Produces: `func (e *Engine) Decisions(bucket, siteLimit, eventLimit int) DecisionSnapshot`
- Produces: `func (e *Engine) NodeTag(candidateID string) string`
- Produces: `type SwitchReason string` 常量 `ReasonConnectionFailure`, `ReasonFasterMember`, `ReasonSlowTransfer`, `ReasonSiteLimited`

- [ ] Step 1: 在 `engine_test.go` 增加失败测试：硬切换（失败排除/重试）产生 `connection_failure`；连续 3 个慢窗软切换产生 `faster_member`；`Decisions` 按 `Used` 倒序并遵守 `siteLimit`/`eventLimit`；站点标签出现在内存视图，`Save` 后快照不含域名；事件环超过 512 条保留最新。
- [ ] Step 2: 运行 `go test ./component/outbound/smart` 确认新测试失败。
- [ ] Step 3: 实现类型与事件环；在 `site` 增加非导出 `label`；`lookupHost` 更新标签（服务域映射为 Google/Microsoft/OpenAI）；硬切换记录 `connection_failure`，软切换记录 `faster_member`（带 `SlowWindows`、`BestMs`、`LatencyMs`），`speedPick` 每个 revision 首次选到备用时记录 `slow_transfer`，`Transfer` 判定 `site_limited` 时记录 `site_limited`；实现 `Decisions` 与 `NodeTag`。
- [ ] Step 4: 运行 `go test ./component/outbound/smart` 通过。
- [ ] Step 5: Commit。

### Task 2: Group 决策映射

**Files:**
- Modify: `component/outbound/smart_group.go`
- Modify: `component/outbound/smart_group_test.go`

**Interfaces:**
- Consumes: `smart.Engine.Decisions`, `smart.Engine.NodeTag`
- Produces: `type SmartBucketDecision`, `type SmartSiteDecision`, `type SmartDecisionEvent`, `type SmartDecisionsSnapshot`
- Produces: `func (g *DialerGroup) SmartDecisions(bucket, siteLimit, eventLimit int) (SmartDecisionsSnapshot, error)`
- Produces: `func (g *DialerGroup) SmartMemberIndex(hashedID string) (int, bool)` (or internal mapping used by snapshot)

- [ ] Step 1: 增加失败测试：Smart 组选择并反馈后，`SmartDecisions` 返回选中成员下标/标签/首响/样本数；事件节点映射到正确下标；非 Smart 组返回错误；禁用成员/未知哈希安全处理。
- [ ] Step 2: 运行 `go test ./component/outbound` 确认失败。
- [ ] Step 3: 实现快照映射，确保不持有锁期间引用 engine 内部指针。
- [ ] Step 4: 运行 `go test ./component/outbound` 通过。
- [ ] Step 5: Commit。

### Task 3: Native API 端点与文档

**Files:**
- Modify: `component/nativeapi/types.go`
- Modify: `component/nativeapi/handlers_groups.go`
- Modify: `component/nativeapi/logging.go`
- Create: `component/nativeapi/handlers_groups_smart_test.go` (or extend `groups_test.go`)
- Modify: `cmd/nativeapi_groups.go`
- Modify: `cmd/nativeapi_smart_test.go`
- Modify: `docs/zh/development/api.md`

**Interfaces:**
- Consumes: `outbound.DialerGroup.SmartDecisions`, existing `memberIDAt`、`activeGeneration`、`findGroup`
- Produces: `type GroupSmartDecisionsProvider interface { GetGroupSmartDecisions(context.Context, string, int, int) (*SmartDecisions, error) }`
- Produces: HTTP `GET /api/v1/groups/{group_id}/smart-decisions?site_limit=&event_limit=`

- [ ] Step 1: 增加失败测试：handler GET 转发 limit、非法 limit 400、未知组 404、非 Smart 组 422、POST 405；cmd provider 返回 `n_...` 成员 ID、时间 RFC3339 和事件原因；日志路由归一化到 `/api/v1/groups/{group_id}/smart-decisions`。
- [ ] Step 2: 运行 `go test ./component/nativeapi ./cmd` 确认失败。
- [ ] Step 3: 实现类型、可选接口与路由/参数解析；`cmd/nativeapi_groups.go` 实现 provider 方法并检查 Smart 策略；更新文档与 logging 表。
- [ ] Step 4: 运行定向测试与 `go test ./...`、`go vet ./...`。
- [ ] Step 5: Commit。
