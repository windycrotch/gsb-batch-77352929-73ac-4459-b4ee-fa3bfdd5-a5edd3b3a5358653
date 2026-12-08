package mcp

import (
	"context"
	"strings"
	"testing"

	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/util/gconv"
)

// TestExecSqlReadonlyEnforcement 端到端验证：只读模式下任何会改动数据的语句
// 都在真正执行前被拒绝，且拒绝结果与执行失败可区分。
func TestExecSqlReadonlyEnforcement(t *testing.T) {
	defer setReadonly(true)()
	ctx := context.Background()

	// 准备表（直接走后端，不经过工具准入）
	if _, err := g.DB().Exec(ctx, "CREATE TABLE IF NOT EXISTS ro_test (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := g.DB().Exec(ctx, "DELETE FROM ro_test"); err != nil {
		t.Fatalf("clean table: %v", err)
	}

	// 1. 各类伪装写语句：必须全部在执行前被拒绝
	rejectedSqls := []string{
		"INSERT INTO ro_test (id, name) VALUES (1, 'a')",
		"-- 注释\nINSERT INTO ro_test (id, name) VALUES (2, 'b')",
		"/* 注释 */ DELETE FROM ro_test",
		"# 注释\nUPDATE ro_test SET name = 'x'",
		"SELECT * FROM ro_test; DROP TABLE ro_test",
		"\n\n\tDELETE FROM ro_test",
	}
	for _, sql := range rejectedSqls {
		res, err := McpTool.ExecSql(ctx, makeReq(map[string]any{"sql": sql}))
		if err != nil {
			t.Fatalf("call failed: %v", err)
		}
		env := expectCode(t, res, CodeRejectedReadonly)
		if !strings.Contains(env.Message, "未执行") {
			t.Errorf("reject message should state not-executed, got: %s", env.Message)
		}
	}

	// 2. 验证表确实未被改动（拒绝发生在执行前）
	rows, err := g.DB().Query(ctx, "SELECT count(*) AS c FROM ro_test")
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if got := gconv.Int(rows.List()[0]["C"]); got != 0 {
		t.Fatalf("table was modified despite readonly rejection, rows=%d", got)
	}

	// 3. 只读语句正常执行
	res, err := McpTool.ExecSql(ctx, makeReq(map[string]any{"sql": "SELECT * FROM ro_test"}))
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}
	expectCode(t, res, CodeOK)

	// 4. 执行失败（表不存在）与准入拒绝可区分
	res, err = McpTool.ExecSql(ctx, makeReq(map[string]any{"sql": "SELECT * FROM no_such_table"}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	env := expectCode(t, res, CodeExecFailed)
	if env.Code == CodeRejectedReadonly {
		t.Fatal("execution failure must be distinguishable from readonly rejection")
	}

	// 5. 参数错误
	res, err = McpTool.ExecSql(ctx, makeReq(map[string]any{}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeInvalidArgument)
}

// TestExecSqlBackendDown 数据库不可用时返回 BACKEND_UNAVAILABLE，与执行失败可区分。
func TestExecSqlBackendDown(t *testing.T) {
	defer setReadonly(false)()
	restore := useMysqlDeadEnd()
	defer restore()

	res, err := McpTool.ExecSql(context.Background(), makeReq(map[string]any{"sql": "SELECT 1"}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeBackendDown)
}

// TestExecSqlWritableWhenNotReadonly 非只读模式下写语句可正常执行。
func TestExecSqlWritableWhenNotReadonly(t *testing.T) {
	defer setReadonly(false)()
	ctx := context.Background()

	if _, err := g.DB().Exec(ctx, "CREATE TABLE IF NOT EXISTS rw_test (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	res, err := McpTool.ExecSql(ctx, makeReq(map[string]any{"sql": "INSERT INTO rw_test (id) VALUES (1)"}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeOK)
}
