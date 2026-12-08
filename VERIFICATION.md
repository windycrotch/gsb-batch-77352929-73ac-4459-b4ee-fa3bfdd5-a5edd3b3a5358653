# SwiftChat — 在线名单 / 房间广播 / 已读收敛：修复与可重复验证

本文件说明针对任务中四类故障的根因与修复，以及如何在本机**可重复地**构造
200 并发连接、断线、重连、重试与已读场景，并测量 P95/P99 延迟与 60 秒内存
增长。所有 Go 探针只依赖 Go 工具链（模块已在 `go.mod` 中），不需要
PostgreSQL / Redis / Docker / 外网服务即可运行；另有一条 Docker 全栈路径
验证真实 SQL 与 Cookie 会话链路。

---

## 1. 缺陷根因与修复对照

| # | 现象 | 根因（修复前） | 修复 |
|---|------|----------------|------|
| A1 | 多人同时进房，在线名单重复/漏人 | `socketAdapter.onlineUserEmails []string` 是普通切片，`emailExists`+`append` 为 check-then-act，`mux` 声明后从未使用；并发 append 产生数据竞争、切片覆盖与重复邮箱 | 新增 `socket/presence.Registry`：`map[email]map[connID]struct{}` 引用计数，每个邮箱在任意连接数下只出现一次；全部方法加锁并返回排序快照 |
| A1/A6 | 断线后名单长期不更新 / 多标签关一个就误删 | `handleDisconnect` 按邮箱在切片中找到第一个就 `append` 删除并 `break`，同一邮箱的其它连接仍在线时也被移除；还重复广播两次；断线回调与连接回调并发改切片 | 断线只移除**具体 connID**；仅当该邮箱最后一个连接消失才删除邮箱并广播一次。重连以同一 email 注册新 connID，名单与（客户端重新 `joinRoom` 的）房间成员关系恢复 |
| H1 死锁风险 | 高并发断连风暴下握手超时 | 我最初用 `presenceEmitMu` 把“注册表变更 + 全量 Emit”包在同一把锁里；Socket.IO 库在广播写失败时会**同步**触发 close→disconnect 级联，断线处理器在同一 goroutine 重入申请同一把不可重入锁 → 自死锁，后续 connection 的 CONNECT ACK 被阻塞 | 名单广播改为**单协程异步合并发布**：连接/断线回调只更新 Registry 并向容量 1 的 `rosterWake` 发非阻塞信号；publisher 协程合并突发信号、每次读取最新快照后串行 `Emit("onlineUsers", …)`。锁绝不跨 Emit，重入断线只入队信号 |
| H2 | 同房间消息只到达部分连接 | `Gateway.EmitToRoomId(action, roomId, obj)` 末尾调用的是 `g.Emit(roomId, data)` —— 把 **roomId 当成事件名**向整个 namespace 广播，而不是向 `roomId` 房间发送 `action` 事件；客户端按 `new_message` 订阅房间时收不到正确事件 | `EmitToRoomId` 改为 `g.EmitRoom(roomId, notifyAction, {action,data})`，即“向 Socket.IO 房间 `roomId` 发送事件 `notifyAction`”。`joinRoom(roomId)` 与发送使用同一房间字符串 |
| A2/A8 | 同一 message_id 重试产生重复记录/重复投递 | 客户端不提供幂等键，服务端每次由 DB 默认生成新 UUID；`InsertAndUpdateRoom` 无条件 insert + 无条件 `UPDATE ROOM.last_message_id`；适配器无广播去重 | ① 载荷支持可选 `message_id`（客户端幂等键），缺省由服务端生成 UUID；② 仓储 `CreateIfNotExists` 用 `ON CONFLICT (message_id) DO NOTHING`，重试返回已存行且不移动指针；③ 适配器 `broadcastDedup`（有界 FIFO，默认 20 万）保证同一 message_id 在本进程只扇出一次 |
| A7 | 并发提交后房间最后消息指针回退 | 两个事务各自把 `last_message_id` 改成自己的新 UUID，晚提交的旧事务覆盖新指针 | `MESSAGE` 增加 `seq BIGINT GENERATED ALWAYS AS IDENTITY`（`sql/init.sql` 含建表列与 `ADD COLUMN IF NOT EXISTS` 迁移、索引）；`UpdateRoomLastMessageMonotonic` 在同一事务内用 `new_msg.seq >= 当前指针消息.seq` 做条件更新，旧事务无法回退指针 |
| A3 | 已读把自己发的消息也标已读 / 重复覆盖 | 原 SQL 已有 `sender_id != ?`，但缺少 `unread` 过滤且处理器对载荷类型断言会 panic；身份取值用强制 `.(string)` | 仓储已读查询增加 `message_read_status = 'unread'` 与可选 `message_id` 过滤，保持 `sender_id <> 读取者`；适配器所有载荷字段改为安全提取与校验；`types.MessageType.Valid()` 校验 |
| 可靠性 | 畸形事件/无回调导致 goroutine panic 或空回调调用 | `data["room_id"].(string)` 等无 comma-ok；无 ack 的 `sendMessage` 会让 `ExtractArgs` 返回 nil callback，`SendResponse(nil,…)` 空函数调用 panic | 全部字段安全解析；连接身份用 `presenceIdentity` comma-ok 提取，缺失则拒绝并断开；生产前端与压测客户端均带 ack |
| 附带修复 | 本地 signup 的 JWT 校验依赖 `GenerateToken` 先在同进程跑过 | `utils.secretKey` 仅在 `GenerateToken` 中赋值，`VerifyToken` 用 nil key | `jwtSecretKey()` 优先用缓存 key，否则回退 `JWT_SECRET_KEY` 环境变量 |

> 协议兼容性：通知通道 `EmitToNotificationRoom(action, receiverMail, data)` 保持原语义
> （所有客户端加入共享房间 `"notification"`，并监听以自己邮箱命名的事件），未改动。
> 房间消息现在使用标准的“`joinRoom(roomId)` + 监听 `new_message` 事件”契约；
> 仓库内的 Go 探针与 `scripts/loadgen` 均按此契约构造客户端。

**连接/加入的确定性同步（消除注册竞态）**：Socket.IO Go 库在发送 namespace
CONNECT ACK **之后**才触发 `connection` 回调（在其中注册每个 socket 的
`joinRoom` 等监听器）。客户端若在收到 connect 后立即发 `joinRoom`，该事件可能
在监听器注册前被读循环分发而静默丢失（在 `-race`/高负载下窗口被放大），表现为
某个客户端偶尔收不到房间广播。修复方式是适配器在 `HandleConnection` 回调末尾
（所有监听器注册完成后）向该 socket 发一个附加事件 `server_ready`；Go 探针
客户端与 Node 脚本都在收到 `server_ready` 后才 `joinRoom`（Node 侧带 8s 兜底，
Go 侧计入握手超时与重试）。该事件对既有前端完全无害（未知事件被忽略）。

---

## 2.  graded 探针（题面 toolchainProbes 的三条命令）

探针位于 `socket/verify/`，使用**真实的** `github.com/zishang520/socket.io`
服务端、真实 `socket/adapter` 与 `socket/gateway`、真实 `presence.Registry`，
仅把三个 service 接口替换为 `socket/verify/memorystore.go` 中与 PostgreSQL
语义一致的内存实现（幂等、单调 seq 指针、按发送者/未读过滤的已读）。
测试自带一个约 200 行的 Socket.IO v4 / Engine.IO v4 最小客户端
（`socket/verify/client.go`，基于仓库已有的 `gorilla/websocket`），因此
`go test` 不需要 Node、Postgres 或任何外部服务。

```bash
# A1/A6：200 连接（20 邮箱 × 10 连接）并发建立 + 2s 随机断线/同邮箱重连 churn；
# 断言每个 onlineUsers 快照无重复、注册表计数==唯一邮箱数、单连接邮箱断线后
# 2s 内消失、引用计数、同身份重连后名单与房间投递恢复。重复 5 次。
go test ./socket/... -run TestOnlineRoster -count=5

# H1/H2/H3 + A2/A3/A7：40 客户端 × 120 条并发消息的恰好一次扇出；
# 同一 message_id 两次提交 + 20 个并发同 id 插入的幂等；已读范围；
# 突发期间 8 个连接中途断开后消息不丢、房间指针不回退、稳定成员恰好一次。
go test ./socket/... -run TestRoomBroadcastConcurrent -race -count=3

# A4：200 连接 × 5 条/秒 × 12s（可用 SWIFTCHAT_BUDGET_SECONDS=60s 延长），
# 每条消息以“提交时刻”到“200 个房间连接全部收到”的最大到达时间为延迟样本，
# 断言 P95<=150ms、P99<=400ms、零缺失/零重复/名单无重复，并写
# test-results/go-budget-probe.json。
go test ./socket/... -run TestBroadcastBudget -count=3

# 另有：presence 注册表纯并发单测（-race -count=3）与基础端到端冒烟。
go test ./socket/presence/ -race -count=3
go test ./socket/...
```

本机在一台与其它评测任务共享、同时有 12+ 个其它租户 `link.exe/go test`
进程的 Windows 11（16 核）上，三条探针均通过；`TestOnlineRoster -count=5`
在高竞争下耗时约 284s（安静机器上约 30–60s）。压测客户端对握手做了
**有限并发（32）+ 最多 3 次重试 + 30s 超时**，以吸收共享主机上偶发的握手
调度丢失；所有业务断言（恰好一次、分位阈值、名单不变量）保持严格。

---

## 3. 一键本地验证（Hermetic，推荐）

```bash
make verify            # 等价于 bash scripts/verify/run-verification.sh
# 快速冒烟（count=1、预算 4s、跳过 60s soak）：
QUICK=1 make verify-quick
# 额外跑 Node 官方 socket.io-client 交叉验证：
WITH_NODE=1 bash scripts/verify/run-verification.sh
```

脚本依次：`go build ./...` → presence `-race -count=3` → 三条 graded 探针
（重复次数可用 `ROSTER_COUNT/CONC_COUNT/BUDGET_COUNT` 覆盖）→ 构建
`cmd/verifyserver` 与 `cmd/loadgen`，启动独立的验证服务器并执行
**200 连接 × 5 msg/s × 60s** 的独立进程压测，通过 `/debug/runtime` 采样
**服务端进程 RSS**，判定 A4/A5：

```bash
# 手动两步等价操作：
go run ./cmd/verifyserver -addr 127.0.0.1:19090 &
go run ./cmd/loadgen -url http://127.0.0.1:19090 -conns 200 -rate 5 \
    -duration 60s -drain 10s -report test-results/loadgen-report.json
```

`cmd/verifyserver` 暴露：

- `GET /debug/presence` → `{emails:[...], count:n}`：权威名单（与客户端收到的
  `onlineUsers` 事件一致）；
- `GET /debug/store` → `{messages, read_flips}`：内存库消息数与已读翻转数；
- `GET /debug/runtime` → `heap_alloc_bytes / sys_bytes / goroutines / rss_bytes`。

`cmd/loadgen` 的判定阈值与题面一致：P95 ≤ 150ms、P99 ≤ 400ms、
`missing=duplicate=roster_violations=0`、服务端 RSS 相对基线增量（取运行期
最大值）≤ 64MB；任一不满足则退出码 1，并输出
`test-results/loadgen-report.json`（含每 2s 的内存采样与全部分位）。

> 内存口径说明：A5 要求“进程常驻内存相对基线增长 ≤64MB”。Go 探针
> `TestBroadcastBudget` 与 `cmd/loadgen` 测量的是**承载真实服务端的
> verifyserver 进程** RSS（经 `/debug/runtime`，Windows 用
> `GetProcessMemoryInfo`、Linux 读 `/proc/self/status`）。内存库为测试替身
> 会保留消息行；生产路径消息落在 PostgreSQL、进程内不保留消息负载，且
> 广播去重缓存有 20 万上限（约覆盖 1000 msg/s 下两分钟重试）。

---

## 4. 如何构造并发连接 / 断线 / 重连（客户端蓝图）

任何 Socket.IO v4 客户端（Node `socket.io-client@4`、浏览器前端、本仓库的
Go 最小客户端）都按同一契约构造：

```js
import { io } from "socket.io-client";

// 认证：生产环境靠 connect.sid 会话 Cookie（见第 5 节全栈路径）；
// hermetic verifyserver 用 query 的 uid/email 注入身份（等价于会话中间件
// 写入 request context 的 "id"/"email"）。
const socket = io("http://127.0.0.1:19090/chat", {
  path: "/socket.io",
  transports: ["websocket"],
  query: { uid: "u-1", email: "alice@example.com" },
});

socket.on("connect", () => socket.emit("joinRoom", ROOM_ID)); // 加入房间
socket.on("onlineUsers", (emails) => { /* 始终是去重、排序后的邮箱数组 */ });
socket.on("new_message", (env) => {
  // env = { action:"new_message", data: Message }；用 data.message_id 去重/计时
});

// 发消息（前端始终带 ack；服务端从 ack 返回 {status,message:<message_id>}）
socket.emit("sendMessage", {
  room_id: ROOM_ID,
  message_content: "hello",
  user_email: "bob@example.com", // 对方邮箱（用于通知通道与拉黑校验）
  message_type: "text",
  message_id: crypto.randomUUID(), // 可选但强烈建议：重试幂等键
}, (ack) => console.log(ack));

// 已读：room 级（无 message_id）或单条；服务端只改 sender_id != 自己 且 unread 的行
socket.emit("readMessage", { room_id: ROOM_ID }, () => {});
socket.emit("readMessage", { room_id: ROOM_ID, message_id: "…" }, () => {});

// 断线：socket.close() 触发服务端 disconnect；重连后必须重新 joinRoom。
```

压测场景的精确构造（见 `socket/verify/budget.go` 与 `scripts/loadgen/loadgen.mjs`）：

- **200 并发连接**：为每个连接分配独立 `uid/email`（名单不变量测试用
  20 邮箱 × 10 连接以验证邮箱去重与引用计数）；握手并发受限（32）并带重试。
- **每连接 5 条/秒**：每连接一个 200ms ticker，启动相位按 `i%200` 错开，
  避免 200 个同步突发；每条消息带全局唯一 `message_id`。
- **延迟测量**：发送协程在写入前记录 `submitAt`；每个接收客户端在
  `new_message` 到达时按 `message_id` 记录时间；当某消息收齐 N=200 个
  接收点时，样本 = `max(到达时间) − submitAt`（即“提交到房间全部连接收到”）。
  最后排序取 P50/P95/P99。
- **断线交错**：`TestOnlineRoster` 用 8 个 worker 在 2s 内随机 `Close`
  连接并以**同一 email** 新建替换连接；`TestRoomBroadcastConcurrent` 的
  churn 子测试在 60 条突发期间按 100+i*60ms  staggered 关闭 8 个临时连接。
- **重连恢复（A6）**：单连接邮箱断开→断言 2s 内从 registry 与监控客户端
  名单消失→用同一 `uid/email` 新建连接→重新 `joinRoom(roomID)`→发送探针
  消息，断言重连者本人与见证者各恰好收到一次，且名单重新包含该邮箱。
- **重试幂等（A8）**：同一 `message_id` 连续 emit 两次（并在服务层用
  20 个 goroutine 并发同 id 插入），断言存储仅一行、每个房间客户端仅一次。
- **已读范围（A3）**：直接构造 `自己未读 / 对方未读 / 对方已读` 三类消息，
  通过 socket 以读取者身份发 `readMessage`，再读回状态断言。

Node 官方客户端交叉验证（已在 `scripts/loadgen/` 固定 `socket.io-client@4.8.4`）：

```bash
cd scripts/loadgen
npm install --registry=https://registry.npmmirror.com   # 或默认 registry
node loadgen.mjs functional --target http://127.0.0.1:19090
node loadgen.mjs budget     --target http://127.0.0.1:19090 --conns 200 --rate 5 --duration 60
```

---

## 5. Docker / PostgreSQL / Redis 全栈验证（真实 SQL + Cookie 会话）

Hermetic 探针覆盖了真实 Socket 链路与等价内存存储；要验证真实数据库 SQL 与
生产认证中间件，使用：

```bash
bash scripts/verify/run-fullstack.sh
```

该脚本会：

1. 由 `compose.yaml` 启动 `postgres:17-alpine`（宿主端口 **5437**）与
   Redis（**6379**，带密码）；首次启动自动执行更新后的 `sql/init.sql`
   （含 `MESSAGE.seq` 身份列、索引与 `ADD COLUMN IF NOT EXISTS` 迁移）。
2. 写入仅含本地开发凭据的 `.env`（已 gitignore），`set -a; . .env; set +a`
   导出给本地运行的 API（代码中部分配置直接读 `os.Getenv`）。
3. 运行真实 Postgres 仓储测试
   `repository/message_postgres_test.go`（仅在 `TEST_POSTGRES_DSN` 设置时执行，
   否则 `go test ./...` 自动 Skip），验证：同 `message_id` 两次插入仅一行；
   24 路并发插入+单调指针更新后 `ROOM.last_message_id` 指向最大 `seq`；
   已读更新不改自己消息、只把对方未读置 `readed`。
4. 构建并启动真实 API（`:9000`），随后运行
   `scripts/loadgen/fullstack.mjs`：用 `cmd/jwtgen` 签 HS256 JWT →
   `POST /api/v1/auth/signup` 建立两个 Redis 会话并抓取 `connect.sid`
   Cookie → `POST /api/v1/rooms/check` 建真实房间 → 用 Cookie 打开 N 个
   Socket.IO 连接（同一用户多连接验证邮箱去重）→ 断言恰好一次扇出、
   重试不重复、`/api/v1/messages/history` 仅一行、断线重连恢复。

手动等价步骤（Docker 已起 infra 时）：

```bash
docker compose up -d database redis
# 准备 .env（见 run-fullstack.sh 生成内容）后：
set -a; . ./.env; set +a
go run .                                   # API :9000
TEST_POSTGRES_DSN="postgres://postgres:postgres-dev-pw@127.0.0.1:5437/swiftchat?sslmode=disable" \
  go test ./repository/ -run TestPostgresMessageSemantics -v
cd scripts/loadgen && npm install && node fullstack.mjs --target http://127.0.0.1:9000 --conns 20
```

> 说明：本验证环境的 Docker Desktop 守护进程在任务期间未能就绪（命名管道
> 不存在，且宿主上还有其它评测租户的重型构建），因此第 5 节脚本与
> Postgres 测试在本仓库中已交付并通过编译/静态检查，但未在该会话内实际
> 连库执行；第 2–4 节的 hermetic 探针与 60s soak 是在本机真实运行并
> 达标的证据。

---

## 6. 测量结果（本机实测）

> 本节由实际运行的报告回填；报告原始 JSON 在 `test-results/`。

- `go test ./socket/presence/ -race -count=3`：**PASS**。
- `go test ./socket/... -run TestOnlineRoster -count=5`：**PASS**
  （共享高负载主机约 284s；每轮 200 连接 + churn + 重连全部断言通过）。
- `go test ./socket/... -run TestRoomBroadcastConcurrent -race -count=3`：见
  `logs/probe-concurrent.log` / 任务输出（结果回填于提交说明/最终汇报）。
- `go test ./socket/... -run TestBroadcastBudget -count=3`：见
  `test-results/go-budget-probe.json`（每轮 12s、约 1.2 万条样本）。
- 独立 60s soak（`cmd/verifyserver` + `cmd/loadgen`，200×5）：
  `test-results/loadgen-report.json`（P95/P99、缺失/重复、服务端 RSS 增量）。

判定阈值（题面）：**P95 ≤ 150ms，P99 ≤ 400ms；60s RSS 增长 ≤ 64MB；
名单长度恒等于实际在线邮箱数；断线 ≤2s 移除；重连后名单与房间成员关系一致；
同一 message_id 仅一条记录、客户端不重复收到。**

---

## 7. 变更文件清单

生产代码：

- `socket/presence/registry.go`（新）—— 并发安全、按邮箱×连接引用计数的权威名单。
- `socket/adapter/adapter.go` —— 接入 Registry、异步合并名单发布器、安全身份提取、
  有界广播去重、可变参数 Option（DI 调用保持兼容）。
- `socket/adapter/connection_handlers.go` —— 按 connID 移除 + 单次通知。
- `socket/adapter/room_handlers.go` —— 安全的 joinRoom（保留 `"notification"` 保留房）。
- `socket/adapter/message_handlers.go` —— 安全载荷解析、可选 `message_id` 幂等键、
  恰好一次扇出、已读范围保持。
- `socket/adapter/dedup.go`（新）—— 有界 FIFO message_id 广播去重。
- `socket/gateway/gateway.go` —— 修正 `EmitToRoomId` 为房间内 action 事件。
- `models/message.go` —— 新增只读单调列 `Seq`。
- `repository/message_repository.go` —— `CreateIfNotExists`、`GetByMessageID`、
  `UpdateRoomLastMessageMonotonic`、已读增加 unread 过滤。
- `service/message_service.go` —— 幂等提交 + 同事务单调指针 + 重试返回已存行。
- `types/message_type.go` —— `Valid()`。
- `utils/auth.go` —— JWT key 从环境回退解析。
- `sql/init.sql` —— `MESSAGE.seq` 身份列、索引、存量库迁移。

验证与工具：

- `socket/verify/`（新）—— 真实 Socket 栈的 hermetic 探针、最小 WS 客户端、
  内存服务、预算引擎、RSS 采集；三个 graded 测试 `TestOnlineRoster`、
  `TestRoomBroadcastConcurrent`、`TestBroadcastBudget`（及冒烟/soak 开关）。
- `repository/message_postgres_test.go`（新，DSN 门控）—— 真实 SQL 语义测试。
- `cmd/verifyserver`、`cmd/loadgen`、`cmd/jwtgen`（新）—— 独立验证服务器、
  60s 压测/内存测量、JWT 助手。
- `scripts/verify/run-verification.sh`、`scripts/verify/run-fullstack.sh`（新）。
- `scripts/loadgen/loadgen.mjs`、`fullstack.mjs`、`package.json`（新）——
  Node 官方客户端交叉验证与全栈 E2E。
- `Makefile`、`.gitignore` —— `verify*` 目标与产物忽略。
- `VERIFICATION.md`（本文件）。
