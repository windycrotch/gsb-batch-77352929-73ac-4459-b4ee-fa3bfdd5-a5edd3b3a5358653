# 共享页空间一致性 — 本地验证工具

本目录是针对「加入共享页 / 调整顺序 / 所有者撤销链接」并发一致性的**自造本地样例**验证工具，
只依赖本机 MySQL 与一个内置的 Redis 协议样例服务，不使用任何真实第三方凭据。

## 文件

| 文件 | 作用 |
| --- | --- |
| `local_env_setup.py` | 初始化/重置本地 MySQL（`forget_url` 库表，schema 取自 `app/dal/gensql/*.sql`）：用户 1（所有者）/2（成员）、200 条 Base58 安全 ID 的成员条目、撤销池/加入池页面，并向 Redis 写入 `auth:tk:*` 测试 token。 |
| `fake_redis.py` | 极简线程安全 RESP2/RESP3 样例 Redis（内存 KV + TTL），实现服务端 token 读取所需的 `PING/HELLO/GET/SET/DEL/EXPIRE/...`。生产环境仍使用真实 Redis。 |
| `space_consistency_check.py` | HTTP 验收与压测：`acceptance` 阶段覆盖 A1–A8；`stress` 阶段以 20 个写 worker（6 加入循环 + 8 乐观排序 + 6 撤销）和 8 个读线程持续压测，统计 `getMySpace` P95/P99、服务进程 RSS 增长、goroutine 数与最终不变量。 |

Go 侧另有不依赖外部服务的真实事务测试（SQLite 驱动 + 进程内分片锁）：

- `app/api/shared_page_sqlite_test.go`：SQLite 建表与测试装置；
- `app/api/shared_page_concurrency_test.go`：A1–A8 场景、20+20 并发加入/排序、混合撤销、200 条目读延迟、可选长稳压测（`SPACE_STRESS_SECONDS`）；
- `app/api/shared_page_test.go`、`app/dal/shared_page_test.go`：go-sqlmock 精确 SQL 断言（用户行 `FOR UPDATE`、批量页面查询、409 回滚、幂等 upsert 等）。

## 一键复现（Windows / Git Bash 示例）

```bash
# 1) 准备一个隔离的本地 MySQL（示例用本机已安装的 MySQL 8.4 二进制，端口 3307）
MYSQLD="/c/Program Files/MySQL/MySQL Server 8.4/bin/mysqld.exe"
DATADIR="$PWD/../temp/mysql3307/data"          # 仓库外的临时数据目录
"$MYSQLD" --initialize-insecure --datadir="$DATADIR"
"$MYSQLD" --datadir="$DATADIR" --port=3307 --mysqlx=0 --bind-address=127.0.0.1 &
MYSQL="/c/Program Files/MySQL/MySQL Server 8.4/bin/mysql.exe"
"$MYSQL" -h127.0.0.1 -P3307 -uroot -e "ALTER USER 'root'@'localhost' IDENTIFIED BY 'pwdTest'; CREATE DATABASE IF NOT EXISTS forget_url DEFAULT CHARACTER SET utf8mb4;"
for f in app/dal/gensql/user.sql app/dal/gensql/unique_pid.sql app/dal/gensql/page.sql app/dal/gensql/user_page.sql; do
  grep -v '^\s*#' "$f" | grep -iv 'DROP TABLE' | "$MYSQL" -h127.0.0.1 -P3307 -uroot -ppwdTest -D forget_url
done

# 2) 启动 Redis 样例（或改用真实 Redis 6379）
python -I verify/fake_redis.py --port 6379 &

# 3) 写入夹具与 token
python -I verify/local_env_setup.py --mysql-port 3307 --mysql-pass pwdTest

# 4) 启动真实服务栈。Windows 上 shipped 的 cmd 依赖仅 Unix 的 endless，
#    可用内置的 verifyrunner（同一套 config/dal/route 装配，net/http 启动）：
( cd app && go build -o ../temp/verifyrunner.exe ./verifyrunner )
( cd app && GOOGLE_KEY=dummy GOOGLE_SECRET=dummy \
  ../temp/verifyrunner.exe ) &        # 需把 app/conf/local.toml 临时指向 127.0.0.1:3307 / 18080

# 5) 确定性验收（38 项断言）
python -I verify/space_consistency_check.py --phase acceptance --base-url http://127.0.0.1:18080

# 6) 5 分钟混合压测与预算测量
python -I verify/space_consistency_check.py --phase stress --duration 300 \
  --base-url http://127.0.0.1:18080 --server-port 18080 \
  --mysql-pass pwdTest --result-file temp/stress-5min.json

# 7) Go 测试（含竞态检测）
( cd app && go test -count=1 ./dal/... ./api/ )
( cd app && go test -race -count=1 -run TestSQLite ./api/ )
```

> 说明：`app/conf/local.toml` 是仓库自带的开发配置（默认 3306/`pwdTest`/80 端口）。
> 上述本地验证对它的临时修改仅用于指向隔离实例，验收后应 `git checkout -- app/conf/local.toml` 还原。

## 验收口径

- 正常加入：新条目追加末尾，`page_conf` 精确反映 R/E/A 链接能力；
- 重复加入同一链接：`already_added=true`，不产生重复行、不改顺序；
- 所有者撤销某类链接：旧链接 `getPage` 返回业务码 404、写路径 `canEditPage` 拒绝；
  已加入条目保留为 `is_not_found=true`、空 `page_conf` 的不可编辑占位；
- 基于过期 `base_page_ids` 的排序返回业务码 409（HTTP 200 信封内 `code=409`，与本仓库
  `TResponse{code,data,msg}` 约定一致），且不写库；
- 20 并发加入 + 20 并发排序：成员行不丢、不重；过期排序全部冲突或串行成功；
- 移除失效占位后用新链接可重新加入并恢复权限；
- 预算（200 条目、20 混合写并发）：`getMySpace` 客户端 P95 ≤ 200ms、P99 ≤ 500ms；
  连续 5 分钟压测服务进程 RSS 增长 ≤ 64MiB，无死锁/长事务/意外错误。
