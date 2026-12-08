# 集群注册 / 名字登记 / 断连回收 / 重连恢复 一致性设计

本文档说明 lotou `topology` 包中多节点状态流转的一致性修复与新增的可重复
样例、测试。对应需求：

- 同一节点名在任一时刻只对应一个有效节点编号；
- 节点断连后，它登记的全部全局服务名立即不可查、不可转发；
- 节点重连并重新登记后，新编号与旧编号不得混用，旧编号残留消息不得投递到新连接；
- 断连回收与重连注册并发时，最终收敛到“新连接有效、旧连接全部失效”；
- 200 节点 × 每节点 50 个全局服务名规模下，按名查询 P95 ≤ 20ms、P99 ≤ 50ms，
  断连后 1s 内完成全部名字回收；
- 主节点停机按“停止接受新注册 → 通知所有从节点退出 → 关闭监听”顺序执行，
  全程 ≤ 5s 且不遗留连接；
- 提供可重复运行的本地多节点样例与测试，覆盖正常注册、断连回收、重连恢复、
  并发注册/断连交叉。

## 1. 原实现的问题

原始 `topology/master.go` + `core/topology.go` 的状态模型存在四类缺陷：

1. **节点身份以“每次分配的节点号”为准，不以节点名为准。**
   `onRegisterNode` 无条件 `GenerateNodeId()` 并写入 `nodesMap[nodeId]`，
   同一节点名重连时会产生两条 `Name` 相同的记录（旧连接尚未被
   `AGENT_CLOSED` 回收时）。
2. **节点号被回收复用（`CollectNodeId` → 空闲向量 → `GenerateNodeId` 优先
   弹出）。** 旧会话登记的服务 ID 高 16 位编码旧节点号；一旦该号被新节点
   （或同一节点的新会话）复用，`forwardM` 用 `nodesMap[nodeId].Agent`
   转发就可能把旧消息送到新连接，表现为“按名字查到的服务时好时坏”。
3. **断连回收与重连注册之间没有连接级栅栏。** `AGENT_CLOSED` 靠遍历
   `nodesMap` 找 `Agent == src`；而重连后的旧关闭事件、旧连接上迟到的
   `RegisterName` 帧都可能在错误的时间点改写索引。
4. **从节点只注册一次（`core.RegisterNode` 内 `sync.Once`），TCP 客户端
   自动重连后不会重新注册节点、不会重新登记全局名**；主节点停机也没有
   带超时和连接清点的有序关闭流程。

## 2. 新的权威状态机：`ClusterRegistry`

新增文件（均在 `package topology`，不依赖 `core` 全局单例，可在单个测试
进程内启动任意多个真实 TCP 节点）：

| 文件 | 职责 |
| --- | --- |
| `cluster_registry.go` | 纯内存、带 `sync.RWMutex` 的权威状态机：节点名→当前会话、节点号→会话、全局名→绑定、连接号→节点名四个索引；单调节点号；epoch 栅栏；原子回收；一致性自检 |
| `cluster_wire.go` | 4 字节小端长度前缀 + JSON 帧协议（与 `network/tcp` 分帧约定一致），控制面人类可读，转发负载为不透明字节 |
| `cluster_master.go` | `ClusterMaster`：TCP 监听、每连接读循环、连接跟踪、广播（帧只编码一次再扇出）、转发解析、三阶段有序 `Shutdown`、生命周期事件 |
| `cluster_node.go` | `ClusterNode`：拨号、注册 RPC（ReqID 关联）、批量登记名、按名查询、转发、心跳、`SimulateNetworkDrop`、`Reconnect`（新连接 + 重新注册 + 重新登记） |
| `cluster_registry_test.go` | 状态机白盒测试（含 24 名 × 40 轮并发交叉、一致性校验） |
| `cluster_test.go` | 真实 loopback TCP 端到端测试（7 个场景） |
| `cluster_scale_test.go` | 200×50 规模 SLA 测试与 benchmark |
| `cmd/lotou-cluster/main.go` | 可运行样例：`demo` / `bench` / `master` / `node` |

### 2.1 三个关键不变量

`ClusterRegistry` 在同一把互斥锁下维护以下不变量（`CheckConsistency`
在测试中反复校验）：

- **一名一会话**：`nodeByName[name]` 至多一个当前 `Session`；因此同一节点名
  在任一时刻只对应一个有效节点号。
- **名索引与会话严格一致**：`names[name]` 绑定的 `(NodeName, NodeID, Epoch,
  ConnID)` 必须等于其属主会话；会话拥有的每个名字也必须在全局索引中。
- **连接精确回收**：`connOwner[connID]` 只指向仍绑定该连接的会话；
  `CloseConnection(connID)` 只回收“当前仍属于该 connID”的会话。

### 2.2 栅栏（fencing）如何消除交叉竞态

每次节点注册（包括同名重连）都分配：

- 一个**单调递增、永不回收**的 `NodeID`（新协议用 uint64，不受旧
  ServiceID 高 16 位限制）；
- 一个全局单调递增的 `Epoch`（会话栅栏令牌）；
- 一个主节点 accept 时分配的 `ConnID`（每条 TCP 连接唯一）。

同名节点从新连接注册时（`RegisterNode` 发现旧会话且 `old.ConnID !=
connID`），在**同一把锁内原子完成**：

1. 从 `nodeByID`、`connOwner`、`nodeByName` 删除旧会话；
2. 把旧会话登记的全部名字从 `names` 删除并作为 `replaced` 返回，主节点
   随即广播 `NameDeleted`；
3. 安装新会话（新 NodeID / 新 Epoch / 新 ConnID）。

此后：

- 旧连接的 `AGENT_CLOSED`/读错误触发 `CloseConnection(oldConnID)`：
  `connOwner` 中已无该 connID（或指向的会话 ConnID 不符）→ 返回
  `WasCurrent=false`，**空操作**，新会话不受影响；
- 旧连接上迟到的 `RegisterNames` 帧：`connOwner[oldConnID]` 不存在 →
  返回 `ErrFencedConnection`，无法重新污染索引；
- 携带旧 NodeID 的转发：`nodeByID[oldNodeID]` 已删除 → 解析失败；即使
  携带旧 Epoch 而 NodeID 碰巧（在本实现中不会复用），
  `ResolveForward` 的 epoch 比对也会拒绝。主节点对这类帧回
  `forward_rejected` 并计数，目标连接永远收不到。

两种事件顺序都收敛：

- **先断连回收、后重连注册**：`CloseConnection(old)` 清空名字与节点，
  `RegisterNode(new)` 建立全新会话；
- **先重连注册、后旧连接关闭**：注册即原子顶替并回收旧名，旧关闭事件
  变为被栅栏忽略的陈旧事件。

白盒测试 `TestRegistry_ConcurrentRegisterCloseCross` 以 24 个节点名、
每名字 40 轮并发 register/close 交错压测，结束后做最终获胜注册并断言
`CheckConsistency()` 无问题；端到端测试
`TestCluster_ConcurrentRegisterDisconnectCross` 用 12 个节点 × 16 轮
真实 TCP “断当前连接 + 并发建新连接同名注册”，最后逐名校验绑定到最终
客户端并完成转发投递。

### 2.3 断连回收的时效

断连检测走 TCP 读循环 EOF/错误（loopback 上关闭即立即感知；长连接另支持
可选应用层心跳与 TCP keepalive）。读循环退出后**同步**调用
`CloseConnection` 完成全部名字删除，并广播一个批量 `NameDeleted` 帧。
实测 50 个名字的回收耗时约 5–6ms（SLA 1000ms）。

## 3. 主节点有序停机

`ClusterMaster.Shutdown(ctx)` 严格按三阶段执行并返回 `ShutdownReport`
时间线：

1. **停止接受新注册**：`BeginDrain()` 置 draining 状态并
   `Registry.MarkClosing()`；此后任何 `register_node` 收到
   `ok=false, reason="master is shutting down"`（测试
   `TestCluster_RegistrationRejectedWhileDraining` 验证）。
2. **通知所有从节点退出**：向当前全部连接写 `exit` 帧（带写超时），
   `ClusterNode` 收到后关闭自身连接；主节点给一个短宽限（默认 800ms，
   且不超过 ctx 剩余预算）轮询连接自行消失。
3. **最后关闭监听**：`listener.Close()`，然后强制关闭残余连接，等待所有
   连接服务 goroutine（`WaitGroup`）退出；返回时 `ActiveConns()==0`。

测试 `TestCluster_ShutdownOrderedAndNoLeaks` 使用 12 个正常节点 + 2 个
无视 Exit 的原始 TCP 对端，断言：总耗时 < 5s、通知连接数 ≥ 14、
返回后跟踪连接数为 0、新 dial 监听端口失败、阶段时间戳
drain ≤ exit-notify ≤ listener-closed、所有正常客户端最终断开。实测
正常节点全部即时关闭时总停机约 10ms；含 800ms 宽限等待的最坏测试场景
约 0.8s。

## 4. 性能（200 节点 × 50 名 = 10000 名）

`TestScale_200Nodes_50Names_QueryAndReclaimSLA` 每次 `go test` 都会
构建完整真实拓扑并断言 SLA；`go run ./cmd/lotou-cluster bench` 输出
同样指标。本机（Windows 11、Go 1.27、loopback）典型结果：

| 指标 | 实测 | 要求 |
| --- | --- | --- |
| 10000 名注册建拓扑 | ~0.4–0.6s | — |
| 按名查询 P95（4000 次、16 并发 worker、端到端 TCP+JSON RPC） | ~0.6–1.0ms | ≤ 20ms |
| 按名查询 P99 | ~1.1–1.5ms | ≤ 50ms |
| 单节点 50 名断连回收 | ~5–6ms | ≤ 1000ms |
| 有序停机（含宽限） | ~0.01–0.8s | ≤ 5s |

查询路径为 `ClusterRegistry` 的 RWMutex 地图查找 + 一次 loopback
请求/响应（ReqID 关联）；广播帧只 JSON 编码一次再按连接扇出。
另有 `BenchmarkRegistryLookup_10kNames`（纯索引）与
`BenchmarkClusterLookupRPC_200x50`（端到端）可用于回归对比：

```bash
go test ./topology/ -run '^$' -bench 'BenchmarkRegistryLookup_10kNames|BenchmarkClusterLookupRPC_200x50' -benchtime=200x
```

## 5. 运行样例与测试

```bash
# 一键演示（真实 loopback TCP，六步场景，失败即非零退出）
go run ./cmd/lotou-cluster demo
# 或
bash scripts/run_demo.sh --nodes 6 --names 10

# 200x50 规模与 SLA 验证
go run ./cmd/lotou-cluster bench
bash scripts/run_bench.sh

# 全部 topology 测试（含并发交叉、规模 SLA、停机/泄漏）
go test ./topology/ -count=1

# 竞态检测（已在本机通过）
go test -race ./topology/ -count=1

# 全仓库测试（旧的无限循环手工 demo 已改为默认 Skip，
# 设 LOTOU_RUN_MANUAL=1 可恢复原长时演示）
go test ./... -count=1
```

多进程本地集群（三个终端，或用脚本思路）：

```bash
go run ./cmd/lotou-cluster master --addr 127.0.0.1:19100
go run ./cmd/lotou-cluster node   --master 127.0.0.1:19100 --name node-1 --names 5
go run ./cmd/lotou-cluster node   --master 127.0.0.1:19100 --name node-2 --names 5
# node 模式内置 500ms 断连巡检：连接丢失后自动 Reconnect（新 nodeID/epoch）
# 并重新登记全部名字；master 收到 Ctrl-C/SIGTERM 后执行三阶段有序停机。
```

测试覆盖映射：

| 需求场景 | 测试 |
| --- | --- |
| 正常注册 / 查名 / 转发 | `TestCluster_NormalRegisterLookupForward`、`TestRegistry_RegisterNamesAndLookup` |
| 断连回收（全部名字不可查、删除广播、<1s、旧绑定转发被拒） | `TestCluster_DisconnectReclaimsAllNamesWithin1s`、`TestRegistry_DisconnectReclaimsAllNames`、`TestScale_200Nodes_50Names_QueryAndReclaimSLA` |
| 重连恢复（新 ID/epoch/connID、名字重绑、新连接收消息、旧残留被栅栏、旧关闭空操作） | `TestCluster_ReconnectRecoveryFreshIDsNoMix`、`TestCluster_ReconnectWhileOldConnAlive`、`TestRegistry_ReconnectSupersedesOldSessionAndFencesStaleClose`、`TestRegistry_CloseBeforeRegisterConverges` |
| 并发注册/断连交叉收敛 | `TestRegistry_ConcurrentRegisterCloseCross`、`TestRegistry_ConcurrentLookupWhileReclaim`、`TestCluster_ConcurrentRegisterDisconnectCross` |
| 停机顺序与连接泄漏 | `TestCluster_ShutdownOrderedAndNoLeaks`、`TestCluster_RegistrationRejectedWhileDraining` |
| 规模性能 SLA | `TestScale_200Nodes_50Names_QueryAndReclaimSLA` + 两个 Benchmark |

## 6. 对旧 `topology.Master/Slave` 路径的同步加固

为保证仓库原有 API（`topology.StartMaster/StartSlave`、
`core.RegisterNode/NameToId`，走 lotou-gob + `core.Message` 的旧线协议）
也具备同样的核心保证，`topology/master.go` 做了对应修复：

- `master` 新增 `nodeByName`（节点名→当前节点号）与 `agentNode`
  （主侧 Agent ServiceID→当前节点号）索引；`Node` 增加 `Epoch`。
- `onRegisterNode` 以节点名为唯一身份：同名新连接注册时先
  `reclaimNodeLocked` 原子顶替旧会话（删除旧节点号与全部同名节点的
  全局名并广播 `NameDeleted`），再分配**单调、不复用**的节点号；
  同连接重复注册幂等返回原节点号。
- `AGENT_CLOSED` 改为按 `agentNode[src]` 精确栅栏回收：仅当该 agent
  仍是该节点号的当前连接时才回收；被顶替的旧连接迟到关闭只记日志并忽略。
- Socket 路径的 `Cmd_RegisterName` 增加 `agentNode[src]` 栅栏，旧连接
  迟到的名字登记被丢弃。
- 名字冲突的键值更新仍保持原“新登记生效”语义，但回收路径现在与
  名字索引、节点索引在同一串行的 master router goroutine 内完成。

旧从节点 `core.RegisterNode` 的 `sync.Once` 语义与 TCP 客户端的按需
重连属于旧框架的既有局限；需要自动重连/重登记的新部署请直接使用
`ClusterMaster`/`ClusterNode`（`cmd/lotou-cluster` 与全部新测试均基于
该栈）。旧的长时手工 demo 测试（根包 `TestMasterManual/TestSlaveManual`、
`topology` 包 `TestMasterManual/TestSlaveaManual`、timer/log/tcp 的
手工 demo）默认 `t.Skip`，设置 `LOTOU_RUN_MANUAL=1` 仍可运行。

## 7. 兼容性与运行环境

- 新增 `go.mod`（module `github.com/sydnash/lotou`，`go 1.21`），
  使这份历史 GOPATH 工程可在现代 Go（本机 go1.27.4）下 `go build ./...`
  与 `go test ./...`；所有第三方依赖仍只有标准库。
- 修复了快照中阻碍测试编译/运行的既有问题：`vector/vector_test.go`
  未使用的 `sort` 导入；旧测试对 `core.RegisterNode(string)` 签名的
  过时调用；`encoding/binary` 测试中匿名结构体使用未导出字段 `a`
  导致反射往返必然丢字段的测试自身缺陷（改为导出字段 `A`）。
- 新增代码全部通过 `gofmt`；`go test -race ./topology/` 通过。
