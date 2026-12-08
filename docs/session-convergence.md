# VPN 会话终态收敛设计（建立 → 断连 → 统计归档 → 恢复）

本文档记录 `VpnSession` 生命周期链路的收敛方案，对应任务验收项 A1–A8。
所有行为均有 `test/services/vpn_session_convergence_test.go` 与
`test/integration/vpn_session_api_test.go` 覆盖。

## 1. 必须成立的不变量

1. **同一用户同一时刻最多一条活跃会话**：`vpn_sessions` 中每个 `user_id`
   至多一行 `disconnected_at IS NULL`。
2. **建连上报幂等**：重复/迟到的建连上报返回首次建立的会话，不新增记录，
   也不删除或替换已有会话。
3. **断连上报幂等且原子**：同一会话的状态翻转只发生一次；重复合法上报用
   最后一次合法上报的累计字节数 reconcile 同一行；`disconnected_at` 单调
   不退步，且任何合法终态时间都 `>= connected_at`。
4. **时间合法性**：`disconnected_at < connected_at` 的上报被拒绝（HTTP 400，
   服务层 `ErrInvalidDisconnectTime`），不产生任何写入，会话保持活跃、字节不变。
5. **统计不重复**：用户用量看板对 `vpn_sessions.bytes_received/bytes_sent`
   做 `SUM`；断连始终原地更新同一行，重复上报不会新增行或累加。周期流量
   明细 `vpn_traffic_stats` 对完全相同的区间上报做指纹去重。
6. **故障原子性**：断连的全部写入在一个数据库事务内完成；失败整体回滚，
   重试得到一致终态（A8 用 SQLite 触发器注入 UPDATE 失败验证）。
7. **重启可恢复**：启动迁移后执行 `database.EnsureSessionIntegrity`，修复
   历史脏数据（重复活跃行、倒置断连时间）并安装唯一约束；文件型 SQLite /
   PostgreSQL / MySQL 均可持久化恢复（A5 用临时文件库关闭重开验证）。

## 2. 关键实现

### 2.1 服务层：`internal/services/session_lifecycle.go`

- **分片 per-user 锁**（64 片，按 `user_id` 的 FNV 哈希）：同一用户的
  Create/Disconnect 在单进程内线性化；不同用户尽量并行。两个上报入口
  （JWT `/api/v1/vpn/sessions` 与 VPN Token `/api/v1/vpn-auth/sessions`）
  各自 new 的 service 实例共享同一个包级锁注册表。
- **Create 事务**内按顺序判定：
  1. 完全相同的建连指纹（user + vpn_ip + client_ip + connected_at）→ 返回原会话
     （即使该会话已被交错的断连关闭，迟到重放也不会复活/新建）；
  2. 用户已有活跃会话 → 合并到最早建立的那条（A1 的“首次那条”）；
  3. 否则插入新行；若撞上数据库唯一约束（跨进程竞争），重读 canonical 活跃行返回。
- **Disconnect 事务**：
  1. 先经模型查询解析 `user_id` 再取锁（避免直接扫描到 `uuid.UUID` 的驱动问题）；
  2. 校验时间与非负计数器；非法即返回哨兵错误，零写入；
  3. 首次断连用条件更新 `WHERE id = ? AND disconnected_at IS NULL` 做
     compare-and-swap，`RowsAffected==0` 时转入重复 reconcile 分支；
  4. 已终态会话的重复合法上报：字节取最后一次合法值，断连时间取
     `max(旧值, 新值)`（单调），reason 以最后非空为准；不插入任何记录。
- `RecoverSessionState()` 暴露启动恢复入口；`ReconcileTrafficStats()`
  提供会话流量明细的归档求和（明细是钻取档案，不与会话累计列叠加进看板）。

### 2.2 持久层约束与修复：`internal/database/session_integrity.go`

`database.Migrate()` 在 AutoMigrate 之后调用 `EnsureSessionIntegrity`：

- 修复倒置时间：`UPDATE vpn_sessions SET disconnected_at = connected_at
  WHERE disconnected_at IS NOT NULL AND disconnected_at < connected_at`；
- 折叠重复活跃行：每组按 `connected_at, created_at, id` 排序，保留最早一行，
  其余在独立事务中置为终态（`disconnected_at = 自身 connected_at`，
  `disconnect_reason = 'RECONCILED'`）；
- 安装硬约束：
  - PostgreSQL / SQLite：部分唯一索引
    `CREATE UNIQUE INDEX ... ON vpn_sessions(user_id) WHERE disconnected_at IS NULL`；
  - MySQL：可空生成列 `active_user_slot VARCHAR(36) GENERATED ALWAYS AS
    (CASE WHEN disconnected_at IS NULL THEN user_id ELSE NULL END) VIRTUAL`
    + 其上唯一索引（MySQL 唯一索引允许多个 NULL，终态行映射为 NULL）。

该流程幂等，可在每次启动或运维重试时执行。

### 2.3 读路径与性能

- `List`、`GetActiveSessions`、`GetUserUsageStats` 的聚合 SQL 保持单表/
  主键 JOIN + `GROUP BY user_id`；`user_id`、`connected_at`、`created_at`
  均有索引，部分唯一索引同时服务“按用户找活跃会话”。
- 修复了 `GET /api/v1/vpn/stats/users` 处理器中分页参数解析失效的问题
  （原来只要带 `page`/`page_size` 就被重置为 1/20），现在正确解析并
  钳制到 `[1,100]`。
- 两个上报 Handler 的错误统一映射：`ErrSessionNotFound→404`、
  `ErrInvalidDisconnectTime/ErrInvalidSessionReport→400`、其余→500；
  JWT 与 VPN Token 两个入口行为一致。
- `database.Initialize` 新增 `sqlite` 类型（`database` 配置项即文件路径，
  带 `_busy_timeout`/WAL），用于本地/小规模部署与真实重启恢复验证。

## 3. 验证命令与结果（本机 Windows + Go 1.27 + SQLite）

题面给定的三条探针：

```bash
go test ./test/services/... ./test/integration/... -run VpnSession -count=1
go test ./test/services/... -run VpnSession -race -count=5
go test ./test/services/... -run VpnSession -bench . -benchtime=3x
```

或 `make test-session-convergence / test-session-race / bench-session`。

三轮压测（200 会话 / 50 用户，每轮每端点 200 次服务层调用）实测 P95：

| 轮次 | 会话列表 P95 | 用户用量统计 P95 |
|------|--------------|------------------|
| 1 | ~2.6 ms | ~1.0 ms |
| 2 | ~2.1 ms | ~1.0 ms |
| 3 | ~2.6 ms | ~1.0 ms |

HTTP 端到端（gin + JWT + 中间件）三轮 P95 约 1.1–3.1 ms，远低于 300 ms
预算且三轮稳定。独立压测命令：

```bash
go run ./cmd/sessionstress -users=50 -sessions=200 -rounds=3 -calls=200
```

覆盖的验收点：A1（`TestVpnSession_A1_*`）、A2（`A2_*`）、A3（`A3_*`）、
A4（`A4_Concurrent*`，含 `-race`）、A5（`A5_Restart*` 与
`A5_RecoveryRepairsLegacyDirtyState`）、A6（`A6_PerformanceBudgetThreeRounds`
与 HTTP 版 `TestVpnSession_API_PerformanceBudgetThreeRounds`、三个 Benchmark）、
A7（`A7_*`）、A8（`A8_*`）。
