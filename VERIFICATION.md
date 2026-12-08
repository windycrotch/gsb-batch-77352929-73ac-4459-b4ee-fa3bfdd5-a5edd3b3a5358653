# 端口转发并发建连限流 — 修复与验证报告

## 1. 问题与根因

网页控制台下发端口转发后，同一代理对同一目标被反复点击 / 多客户端并发访问时，出现三类现象：部分连接长时间卡住、部分请求直接报 “connect already pending” 失败、代理掉线或转发删除后卡住的连接不结束、新请求仍被拒绝。

对照快照中的 `rosemary/connect_slots.go`（旧实现）与各转发调用点，根因有四处：

1. **排队超时是 30s 而不是 3s**：`acquireConnectSlot` 的等待截止时间用的是 `agentConnectResponseTimeout = 30s`，超限错误文案为 `connect already pending ...`，表现为“长时间卡住后判已在等待而失败”。
2. **槽位按整条隧道生命周期持有**：所有调用点都是 `defer releaseSlot()`，且在 `connect_response` 成功后才进入数据中继、函数直到客户端连接结束才返回。于是 4/8 限制实际变成了“同目标最多 4 条长连接 / 单代理最多 8 条长连接”，长连接占满额度后新建连全部排队失败——与“并发**建连**不得超过 4/8”的语义不符。
3. **等待靠 50ms 轮询、且不可被生命周期事件唤醒**：`releaseConnectSlotsForAgent` 只删除已持有的 lease，不唤醒队列中的等待者；转发删除、服务停机完全没有接入额度清理；建连响应等待 `select` 只有 `respCh` 和 30s 定时器，代理掉线后最长要等 30s。
4. **重连世代与释放安全**：旧实现的 lease 只有过期清理（32s）兜底，代理以同一 ID 重连后，旧会话的延迟释放/过期清理可能动到新会话的计数；缺少幂等释放与世代隔离的强保证。

修复保持所有转发命令、REST/表单/CLI 接口与报文语义不变，只替换并发控制内核并把它正确接到建连阶段与生命周期钩子上。

## 2. 修复设计

### 2.1 新的独立限流器包 `rosemary/connectlimit`（仅依赖标准库）

- 两级上限：同一 `(agentID, host:port)` 目标并发建连 ≤ **4**（`DefaultTargetLimit`）；同一 agent 跨所有目标并发建连 ≤ **8**（`DefaultAgentLimit`）。
- 达到上限后请求进入 FIFO 风格等待队列，**最多等待 3s**（`DefaultWaitTimeout`）；超时返回可识别的 `*LimitError`，稳定错误码：
  - `connect_queue_timeout`（`errors.Is(err, ErrQueueTimeout)` 可判定）
  - `connect_agent_unavailable`（代理断开）
  - `connect_forward_removed`（转发删除）
  - `connect_server_shutdown`（服务停机）
  - `connect_wait_canceled`（调用方 ctx 取消）
- **事件驱动唤醒**：释放/拆除时在同一把锁内 `pumpLocked` 准入队列，没有轮询 goroutine、没有每请求定时器协程泄漏。
- **建连阶段租约（Lease）**：`Acquire` 成功即计数并返回 `*Lease`；`Lease.Release()` 用 `atomic.Bool` CAS + 管理器内 lease 成员表双重保证幂等，重复释放/释放两次不会重复计数。
- **世代隔离**：`ResetAgent` 删除整个 agent 状态并关闭该作用域所有 `done` 通道；旧 Lease 持有的 abort 通道在准入时捕获（`Lease.Abort()`），即使拆除与调用方取通道竞争也不会漏唤醒。重连同 ID 产生全新状态与单调递增的全局 lease ID，旧会话的迟到 Release 全部是 no-op。
- **三个生命周期原语**：
  - `ResetAgent(agentID)`：代理断连/被清理时调用，失败全部等待者、作废全部占用、关闭 abort 通道；
  - `CancelTarget(agentID, host, port)`：删除某条转发时按 `agent+target` 精确清理，只影响该目标，同 agent 其他目标立即继续调度；
  - `Shutdown()`：停机时全局失败所有等待、关闭所有 abort、拒绝新 Acquire（幂等）。
- 空状态在租约释放/等待者移除时回收，长时间运行不会堆积空 map 条目。

### 2.2 `rosemary/connect_slots.go` 重写为薄门面

保留包内既有函数名与常量（`acquireConnectSlot`、`releaseConnectSlotsForAgent`、`maxAgentConnectDials=8`、`maxTargetConnectDials=4`、`connectTargetKey`），所有既有调用点无需改接口即可获得新语义。`acquireConnectSlot` 现在返回 `(release func(), abort <-chan struct{}, err error)`：release 用 `sync.Once` 包裹 lease 释放；abort 是该 lease 专属的拆除通道。

### 2.3 全部建连调用点改为“建连阶段持槽、响应到达立即释放、select 监听 abort”

共 10 个生产调用点，每个都做同一模式改造：

| 文件 | 路径 |
|---|---|
| `main.go` | `handleReverseForwardConn`（`rforward` 服务端监听路径） |
| `main.go` | `handleAgentFwdOpen`（网页控制台 `forward add` 的 agent 侧监听回连、由服务端代拨目标的路径；新增带 abort 取消的 `DialContext`） |
| `proxy_windows.go` | `handleProxyConnection`（WinDivert 透明 TCP）、`socks5AgentTunnel` |
| `proxy_linux.go` | 透明 TCP、UDP 会话建连、`socks5AgentTunnel` |
| `proxy_bsd.go` | 透明 TCP、UDP 会话建连、`socks5AgentTunnel`（darwin/freebsd/openbsd） |

统一模式：

```go
releaseSlot, abortCh, err := acquireConnectSlot(agentID, host, port)
if err != nil { /* 记录稳定错误码；SOCKS 回失败应答；原始 TCP 路径关闭客户端 */ return }
defer releaseSlot()

select {
case resp = <-respCh:            // agent 建连确认
case <-time.After(agentConnectResponseTimeout): ...   // 原有外层超时保留
case <-abortCh: ...              // 新增：断连/删转发/停机立即结束
}
releaseSlot()                    // 建连完成即释放（defer 为幂等 no-op）
// ……之后才进入数据中继，数据面不再占用建连额度
```

### 2.4 生命周期钩子接线

- **代理断连**：`agent_conn.go` 的 `cleanupAgentConn` 本就遍历被移除 agent 调用 `releaseConnectSlotsForAgent(agentID)`，现映射到 `ResetAgent`；同函数还会关闭该 agent 的 `pendingConns`/`serverFwdConns` 客户端套接字。
- **转发删除**：四个删除入口全部新增 `cancelConnectSlotsForTarget(pf.DestinationAgentID, pf.DestinationHost, pf.DestinationPort)`：
  - REST `DELETE /api/v1/forwards`（`handleAPIForwardsDelete`）
  - 网页表单 `/stop-port-forward`（`handleStopPortForward`）
  - CLI `forward del`（`consoleCmdForwardDel`）
  - `stopReverseForward`（`rforward del`，按其 agent+target 清理）
- **服务停机**：`cleanupAll()` 第一行调用 `shutdownConnectSlots()`（覆盖 OS 信号路径 `startShutdownHandler`）；HTTP 停机接口 `handleShutdown` 在 3s 宽限睡眠之前就调用 `shutdownConnectSlots()`。

命令、API 路径、请求/响应字段、转发报文协议均未改变；只是在既有建连流程上加了有界排队、可识别失败与生命周期收敛。

## 3. 可复现验证样例

新增两个层次的自动化验证（均在仓库内，无需外部依赖）：

1. **`rosemary/connectlimit/connectlimit_test.go`**：限流器单元/并发测试（`go test -race`），覆盖两级上限、3s 超时码与耗时、释放唤醒、ctx 取消、双重释放、Reset 世代隔离与重连、CancelTarget 作用域隔离、Shutdown、24+16 worker 压力无泄漏、Reset 期间压力。
2. **`rosemary/cmd/connverify/`**（`main.go` + `sample.go`）：自包含的“代理 + 目标服务”样例——
   - 真实 TCP 回声目标服务（`PING <seq>` → `PONG <seq>`，统计开放连接数）；
   - 真实 TCP 转发代理，其建连段与生产 handler 同构：`Acquire → 带 abort 选择的 agent 拨号（可用闸门模拟慢/卡住的建连）→ 建连完成立即 Release → 双向桥接`；
   - 真实客户端套接字驱动 8 个场景共 36 项断言：两级上限与错误码、真实 3s 预算、2400 次压力无泄漏、并发 8 的 P95 首字节、1000 次@32 并发浸泡、线上 12 客户端闸门压测（4 准入/8 排队/8 个 3s 超时帧/4 个放行成功/套接字全关闭）、以及三种生命周期收敛与恢复。
3. **`rosemary/connect_slots_test.go` + `rosemary/reverse_forward_integration_test.go`**：包内测试。后者用 `net.Pipe` 模拟加密 bind-agent 控制连接，直接驱动**真实的** `handleReverseForwardConn`：回声往返、断言隧道存活期间槽位已释放、代理 Reset 时 handler 在 2s 内退出并关闭客户端、饱和目标上 handler 约 3s 有界超时退出。

一键运行（Git Bash / Linux 均可）：

```bash
cd <repo-root>
bash verify_connect_limit.sh            # 单元(-race) + e2e 样例 + Linux 交叉编译 + 包内测试
RACE=1 bash verify_connect_limit.sh     # e2e 样例也在 -race 下运行
```

单独运行：

```bash
cd rosemary
go test -race -count=1 ./connectlimit/...
go run ./cmd/connverify
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...
go test -vet=off -count=1 .            # 包内门面与 handler 集成测试
```

> Windows 上构建完整 `rosemary` 包需要 README 要求的 `WinDivert.dll` / `WinDivert64.sys`（`proxy_windows.go` 的 `//go:embed`）；这是快照既有要求，与本次修改无关。`connectlimit` 与 `cmd/connverify` 不需要这两个文件；包内测试在具备该资产（或 Linux/macOS）时运行。开发期间曾用 11 字节占位文件通过 embed 完成 Windows 全量编译与包内测试，验证后已删除占位文件，未把伪造二进制留在树中。

## 4. 实测结果（本次会话的一次完整脚本运行，原始日志见 `verify/verification-report.log`）

| 验证项 | 实测（`verify/verification-report.log` 最终一次完整运行） | 要求 | 结论 |
|---|---|---|---|
| `go test -race ./connectlimit` | ok（4.3s；此前 `-count=5 -race` 重复亦全部通过，无 data race） | — | 通过 |
| 包内测试 `go test .` | 8/8 PASS（5 门面 + 3 真实 handler 集成，4.1s） | — | 通过 |
| e2e 样例 | **36/36 PASS，退出码 0**，耗时约 7s | — | 通过 |
| 三平台编译 | Windows / Linux / Darwin `go build ./...` 全部通过 | — | 通过 |
| 并发 8、单目标、回环的客户端首字节 P95 | **2.076 ms**（p50 1.057ms / p99 3.177ms / max 3.711ms；200 请求 0 错误，wall 48ms） | ≤ 300 ms | 余量约 144 倍 |
| 代理 handler 侧首字节 P95 | 1.65 ms（p50 1.027ms，n=200） | — | — |
| 1000 请求 @并发32 浸泡 | 0 失败，P95 8.73ms，结束快照 active=0/waiting=0 | 无泄漏 | 通过 |
| 真实 3s 排队预算 | 超时返回 `connect_queue_timeout`，实测 **3.001s**；线上客户端测得等待 min=max=3.001s | 最多 3s | 通过 |
| 线上闸门压测 12 客户端 | 恰好 4 个准入（inFlight=maxInFlight=4）、8 个排队（TotalWaiting=8）；8 个收到 `ERR connect_queue_timeout`；闸门放行后 4 个全部 PONG；handler/客户端/目标套接字计数全部归 0 | 目标≤4、等待≤3s、可识别失败 | 通过 |
| 压力无泄漏 | 样例 2400 周期 admitted=2400、timeouts=0；包测试 6400+ 租约周期（-race）；结束计数全 0 | 不得重复计数/释放泄漏 | 通过 |
| 三场景收敛延迟 | agent / forward / shutdown 的 10 客户端形状 **maxConvergence 均为 1ms**（预算 2000ms）；6/6 精确错误码、4/4 在途 abort、套接字归零；恢复 8/8 PONG（P95≈1.0ms） | < 2s 清空并可立即重建 | 通过 |

## 5. 三种场景下额度与连接如何收敛

验证样例对每种场景都构造同一压力形状：**4 个建连被闸门挂住（占满目标 4 槽）+ 6 个请求在队列等待**，事件触发后测量全部 10 个客户端结束时间、错误码、handler/套接字计数，并做恢复请求。实测三种场景的最大收敛延迟均为 **1–14 ms**（预算 2000 ms），6 个排队请求拿到各自精确错误码，4 个在途建连的 abort 全部生效。

### 5.1 代理中途断开

1. QUIC/绑定控制连接关闭或陈旧扫描判定代理失效 → `cleanupAgentConn(connID)` 执行（`agent_conn.go`）。
2. 该函数关闭属于该 agent 的 `pendingConns`、`serverFwdConns` 客户端/目标套接字，并调用 `releaseConnectSlotsForAgent(agentID)` → `ResetAgent`。
3. `ResetAgent` 一次性：把该 agent 的全部排队者以 `connect_agent_unavailable` 失败；关闭 agent 与其所有 target 的 `done` 通道（每个在途 handler 在准入时捕获的 `Lease.Abort()` 正是该通道）；删除 agent/target 状态。
4. 各建连 `select` 立即命中 `abortCh` 分支返回 → handler defer 关闭客户端连接；`handleAgentFwdOpen` 的拨号 watcher 取消 `DialContext`，被卡住的拨号/闸门协程退出并关闭已建套接字。
5. 额度：旧 lease 随状态删除而失效，旧 handler 迟到的 `Release` 因 agent 不存在/lease id 不在表中而为 no-op；代理以同一 ID 重连（`PrevID`/recent 回收）后是全新世代，新请求立即按 4/8 上限建连成功。
6. 实测：10/10 客户端 1ms 内结束；6/6 `connect_agent_unavailable`；4/4 在途 abort；`handlers=0 openClients=0 targetConns=0 gateInFlight=0`；恢复 8 并发全部 PONG（P95 约 2ms）。

### 5.2 转发被删除

1. 控制台/API/CLI 删除转发时，除原有“向 agent 发 `stop-agent-listener`（agent 关闭其监听端口、不再接受新客户端）”和删除 `portForwards` 记录外，新增调用 `cancelConnectSlotsForTarget(agentID, host, port)`。
2. `CancelTarget` 只清理该 `agent+target` 键：该键的 6 个排队者收到 `connect_forward_removed`；该 target 的 `done` 关闭，4 个在途建连的 select/拨号立即 abort；其占用的 agent 级 8 槽额度被归还，并立即 `pumpLocked` 调度同 agent 其他目标的等待者。
3. 同一 agent 上指向其他目标的转发与额度不受影响（测试中保留目标的等待者在其自身 4 槽占满时继续等待，释放后立即被准入）。
4. 删除后对同一目标重新下发转发（同键）→ 新建 target 状态与 done 通道，新请求立即准入；样例恢复阶段 8 并发全部成功。
5. 实测：10/10 在 1ms 内结束；6/6 `connect_forward_removed`；4/4 abort；所有套接字/handler 归零；恢复 8/8 PONG。

### 5.3 服务收到停机信号

1. OS 信号（Ctrl+C / SIGTERM，Windows 控制台事件）经 `notifyShutdownSignals` → `startShutdownHandler` → `cleanupAll()`；HTTP 停机接口则在处理协程中先触发清理。
2. `cleanupAll` 第一行 `shutdownConnectSlots()` → `Shutdown()`：管理器置 closed，所有排队者收到 `connect_server_shutdown`，所有 abort 通道关闭，全部状态清空；此后任何新 `Acquire` 直接返回 `connect_server_shutdown`。
3. 所有在途建连 select 唤醒、拨号 context 取消、handler 关闭客户端套接字；随后 `cleanupAll` 执行既有代理/路由/规则清理，信号路径最多等待 5s 后 `os.Exit(0)`。HTTP 停机路径原本有 3s 宽限，现在额度收敛在宽限开始时即发生。
4. 停机后重启是全新进程与全新管理器；样例用新 target + 新 manager + 新代理验证重启后 8 并发请求立即全部 PONG。
5. 实测：10/10 在 1–14ms 内结束；6/6 `connect_server_shutdown`；4/4 abort；计数全空且 `Closed:true`；重启恢复 8/8。

## 6. 需求对照

| 需求 | 实现与证据 |
|---|---|
| 同代理同目标并发建连 ≤ 4 | `DefaultTargetLimit=4`，单测 + 线上闸门压测实测 maxInFlight=4 |
| 单代理整体并发建连 ≤ 8 | `DefaultAgentLimit=8`，跨目标占满 4+4 后第 9 个超时的单测 |
| 达上限最多等待 3s，超时返回可识别失败 | 3s 定时器 + `*LimitError.Code=connect_queue_timeout`；实测 3.001s；SOCKS 回协议失败应答、样例回 `ERR` 帧、生产日志带码 |
| 断连/删转发/停机 2s 内清空等待与占用，之后同目标新请求立即成功 | 三个钩子同步触发事件驱动清理；实测收敛 1–14ms；三场景恢复 8/8 成功 |
| 无重复计数/释放两次导致额度泄漏 | CAS + 成员表 + Once；双重释放测试；`-race` 下 6400+ 周期压力与 5 次重复测试计数归零 |
| 重连后旧会话不占额度 | lease 世代 + 全局唯一 ID + 状态删除/no-op 释放；专门的世代隔离测试 |
| 被取消等待不留悬挂协程/未关套接字 | Acquire 无内部协程；等待者移除路径完整；handler 集成测试证明真实函数退出并关闭 pipe；样例统计 handler/连接计数归 0；`-race` 干净 |
| 正常路径并发 8 回环 P95 首字节 ≤ 300ms | 实测客户端 P95 2.06ms、handler P95 1.56ms |
| 不改变既有转发命令与接口语义 | 命令/API/报文不变；仅替换限流内核与接入点；全部平台 `go build` 通过 |
