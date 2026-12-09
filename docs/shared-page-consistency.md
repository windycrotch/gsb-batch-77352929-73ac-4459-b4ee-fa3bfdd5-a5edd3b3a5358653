# 共享页空间一致性：成员列表唯一可信状态

2026-12-09，分支 `run-A`。针对「加入共享页 / 调整顺序 / 所有者撤销链接」近乎同时发生时的三类故障：
失效条目仍可编辑、过期排序覆盖并发加入、撤销后旧链接仍可读，给出后端一致性加固与完整验证。

## 1. 可信状态与不变量

三类事实分别存放在不同表，职责不重叠：

- **成员关系与顺序**只存在于 `user_page(uid, pid, sort, deleted_at)`，唯一键 `uk_uid_pid(uid, pid)`。
  它是用户空间列表的**唯一可信状态**：`getMySpace` 的条目顺序、条目是否存在都以它为准。
- **链接权限**只存在于 `page` 行的 `readonly_pid / edit_pid / admin_pid` 三个列。
  成员关联不复制页面、不提升权限；`PageConf` 永远由当前 `page` 行与入口 pid 的匹配关系推导。
- **分享链接有效性**就是上述列是否仍等于该 pid；所有者撤销 = 把对应列清空（不删 `page` 行、不删成员关联）。

任意时刻必须满足：

1. 一个 `(uid, pid)` 至多一条有效成员记录：重复加入幂等，不产生重复条目、不改变既有顺序。
2. 成员列表中的每个 pid 都尝试用当前 `page` 行解析；解析不到（链接已撤销/失效）时输出
   `is_not_found=true` 且 `page_conf={}` 的**不可编辑占位**——条目保留、不静默消失、不带旧权限。
3. 排序只能基于服务端当前完整列表做乐观并发校验或保守合并，不能用过期列表覆盖并发加入。
4. 每个写事务要么整体提交，要么整体回滚；不留下半更新的成员行或半清空的链接列。

## 2. 串行化与锁顺序（防死锁、防长事务）

所有改写 `user_page` 成员/顺序的入口（`addSharedPage`、`removeSharedPage`、`savePageIds`、
`createPage`）以及所有者撤销 `removePageLink`，都经过 `dal.WithUserPageLock(ctx, uid, action)`：

1. **进程内按 uid 分片互斥**：固定 256 个 `sync.Mutex` 分片（FNV-32a(uid) 取模）。
   锁表大小恒定，不随用户/请求数增长；同一 uid 的写在单进程内严格串行，
   不同 uid 落在不同分片时仍并发。该层也让不支持 `FOR UPDATE` 的本地 SQLite 验证装置获得等价串行保证。
2. **数据库用户行锁**：事务内先 `SELECT id FROM user WHERE id=? FOR UPDATE`。
   即使空间为空也有稳定锁点；多实例部署时跨进程按同一 uid 串行，后一个事务一定读到前一个已提交的列表。
3. **页面行锁协调撤销**：加入/排序校验新链接时，`GetPageBrief(..., tx)` 对目标 `page` 行加
   `FOR UPDATE`；撤销路径 `UnlinkPageByType` 的所有权读取同样 `FOR UPDATE`，随后的清空 UPDATE 持行锁。

恒定锁顺序为 `user 行 -> page 行 -> user_page 行`。成员事务只锁自己的 user 行，
撤销事务只锁所有者 user 行与目标 page 行，从不等待其他用户的 user 行，因此交叉等待不成环；
事务内只有短查询与单行/批量写入，无网络调用，避免长事务。排序中需要逐个校验的“新 pid”
先去重并按字典序排序后再加锁，统一多 page 行场景下的加锁顺序。

失败路径（校验失败、SQL 错误、409）由 `Q.Transaction` 整体回滚；409 在基线条目读取之后、
任何写操作之前返回。

## 3. 四个操作的语义

### 加入 `POST /space/addSharedPage`
锁 user -> 锁并校验分享 pid 当前有效且归属他人（本人 O 入口返回 `already_added` 与 O 摘要，不建关联）
-> 读当前有序列表 -> `AppendSharedPage`：
- pid 已存在（含软删除旧记录）：直接返回现有顺序与 `already_added=true`，**不写、不改排序**；
  upsert 的 `ON DUPLICATE KEY UPDATE deleted_at=NULL, sort=...` 仅用于复活历史软删除行，
  且对已存在有效行不会改动其 sort（代码在 `already` 分支提前返回）。
- 新 pid：追加末尾，`sort = max(sort)+1`。
- 链接已撤销：page 查不到 -> `ErrNotFound` -> 事务回滚，绝不写入成员。

### 排序 `POST /space/savePageIds`
锁 user -> 读服务端当前列表 `current` -> `ReconcilePageOrder`：
- `check_base=true` 且 `base_page_ids` 与 `current` 不完全相等（顺序/集合任一不同）：
  返回业务码 **409 `Conflict`**（HTTP 信封 `code=409`，与本仓库 `TResponse{code,data,msg}` 约定一致，
  HTTP 状态为 200），提示刷新，不执行任何写。
- 校验通过：请求中的 id 按提交顺序排列；`current` 中未出现在请求里的既有入口追加到尾部——
  遗漏不等于移除，旧客户端的过期列表因此无法覆盖并发加入。
- 请求内重复 id 返回 400；请求中出现的“新 pid”逐个（按规范顺序）锁 page 校验当前可解析，
  失效/非法直接回滚。
- 旧客户端省略 `check_base`（或不带 `base_page_ids`）走保守合并；删除共享入口统一走
  `removeSharedPage`，原页面删除仍走 `deletePage`（连带清理所有成员关联）。

### 移除成员条目 `POST /space/removeSharedPage`
锁 user -> 仅物理删除当前 uid 与该精确分享 pid 的关联（`Unscoped`，不存在也成功）
-> 重读完整 `page_ids` 返回。失效占位可移除；属于自己的 O 页面不允许通过该接口移除。
移除后再加入同一（或新签发的）链接可恢复：物理删除后插入新行；历史软删除行由 upsert 复活。

### 撤销链接 `POST /space/removePageLink`（所有者）
现在与成员写走同一把 uid 维度锁与同一事务边界：校验登录与 `page_type`（readonly/edit/admin）
-> `UnlinkPageByType` 以 `uid + 所有者 O pid` 锁定 page 行、确认所有权、读取当前对应链接列并清空。
- 撤销后任何经旧 R/E/A pid 的 `GetPage/GetPageBrief` 都查不到行 -> 读返回 404（未找到）；
- 写路径 `UpdatePage/TransferCollection` 的 `canEditPage` 经同一解析 -> 返回 NotFound，写入被拒绝
  （匿名写 E 链接本就要求登录，登录态下经旧链接写同样被拒）；
- 成员关联保留，`getMySpace` 把该 pid 渲染为不可编辑占位；
- 所有者可随后重新生成同类链接（新 pid），成员移除旧占位后加入新链接即恢复权限（验收 A7）。

## 4. 读取性能（200 条目预算）

原 `getMySpace` 对每个条目逐条 `GetPageBrief`（N+1，200 次查询）。改为
`dal.Page.GetPageBriefsByIds`：按前缀把 entry id 分到 O/R/E/A 四组，
用一个 `OR` 分组查询（O 组带 `uid` 约束且包在同一 AND 内，不会泄漏到分享分支；
R/E/A 分别匹配对应列，列上均有索引），`Omit(content)`，再按精确 entry id 建 map；
一次空间读取固定为 `user` + `user_page` + `page` 三条 SQL。撤销链接在 map 中缺席即占位。
配合固定 256 分片锁（无 map 增长、无 goroutine 泄漏面），满足 P95/P99 与常驻内存预算。

## 5. 验证（无真实第三方凭据）

- **go-sqlmock 精确断言**（`app/api/shared_page_test.go`、`app/dal/shared_page_test.go`）：
  用户行 `FOR UPDATE`、page 行锁、批量页面 SQL 参数、幂等不写、upsert 复活软删除、
  物理删除作用域、旧基线 409 回滚、占位与数据库错误传播。
- **真实 SQL 事务 + 竞态**（`app/api/shared_page_sqlite_test.go`、`shared_page_concurrency_test.go`）：
  文件 SQLite（手工 SQLite 原生 DDL，规避生成模型里 MySQL 专属 `CHARACTER SET` 标签）+
  单连接装置 + 进程内分片锁，覆盖 A1–A8、20 加入/20 排序并发不丢不重、混合撤销、
  200 条目读延迟；`go test -race -run TestSQLite ./api/` 通过。
- **真实 MySQL 8.4 + 真实 HTTP 栈 + Redis 样例**（`verify/`）：
  自造 3307 隔离 MySQL（schema 取自 `app/dal/gensql`）与 `verify/fake_redis.py` RESP 样例，
  用 `app/verifyrunner`（与 `cmd` 同一套 config/dal/route 装配，Windows 可编译运行）起真实服务，
  `space_consistency_check.py --phase acceptance` 38 项断言全部通过；
  `--phase stress --duration 300` 跑 20 写 worker + 8 读线程的 5 分钟混合压测与预算测量。
- 另将 `cmd/api.go` 的启动从仅 Unix 可编译的 `fvbock/endless` 换为标准库 `net/http`
  + 信号优雅退出，使 `go build ./...` / `go test ./...` 在 Windows 与 Linux/Docker 均可用；
  Linux 容器行为（SIGTERM 优雅排空）保持。

### 实测结果

| 项 | 结果 |
| --- | --- |
| `go build ./...`（Windows，含跨平台 `cmd`/`verifyrunner`） | 通过 |
| `go test -count=1 ./...`（Windows，全模块） | 全部通过，exit 0 |
| `go test -race -count=1 -run TestSQLite ./api/` | 通过（17.6s，无数据竞争） |
| HTTP 验收 A1–A8（真实 MySQL 8.4 + 真实 HTTP 栈） | 38/38 通过 |
| 15s 压测冒烟（20 写 + 8 读，206 条目） | P95 18.6ms / P99 28.2ms；0 意外错误；RSS +1.1MiB；21/21 检查 |
| **5 分钟混合压测**（303.7s，200 条目基线 + 6 撤销池成员，20 写 worker + 8 读线程） | **21/21 检查通过，RC=0**；159,852 次 `getMySpace`；P50 12.0ms / **P95 29.0ms（预算 200ms）** / **P99 51.6ms（预算 500ms）**；写结果 4,500 成功、10,693 次过期排序正确 409、**0 意外错误 / 0 个 5xx / 无死锁**；goroutine 26→36（无泄漏趋势）；服务进程 RSS 32.6→34.6MiB（**增长 +2.0MiB，预算 64MiB**，峰值增长 +12.5MiB 后回落） |

压测期间服务端 GORM 日志（`Debug=true`）与客户端均无 deadlock / `Error 1213` / panic；
RSS 采样在 31–45MiB 区间震荡、无单调增长。客户端与服务同机经 loopback，
且每个读请求额外经过 Python RESP 样例的 token GET 与 HTTP/JSON 序列化，数值偏保守；
生产独立 MySQL/Redis 下延迟只会更低。
