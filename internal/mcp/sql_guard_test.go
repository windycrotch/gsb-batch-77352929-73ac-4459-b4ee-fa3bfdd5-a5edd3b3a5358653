package mcp

import "testing"

// TestCheckReadOnlySQL 覆盖运维反馈的绕过方式：注释、换行、多语句夹带。
func TestCheckReadOnlySQL(t *testing.T) {
	cases := []struct {
		name    string
		sql     string
		allowed bool
	}{
		// —— 正常只读语句：允许 ——
		{"select", "SELECT * FROM users", true},
		{"select lower", "select id, name from t where a = 'x'", true},
		{"select with newline", "\n\t SELECT\n * FROM t\n", true},
		{"show", "SHOW TABLES", true},
		{"desc", "DESC users", true},
		{"describe", "DESCRIBE users", true},
		{"explain", "EXPLAIN SELECT * FROM t", true},
		{"with select", "WITH a AS (SELECT 1 AS x) SELECT * FROM a", true},
		{"pragma read", "PRAGMA table_info(users)", true},
		{"multi read statements", "SELECT * FROM a; SELECT count(*) FROM b;", true},
		{"trailing semicolon", "SELECT * FROM t;", true},
		{"string contains keyword", "SELECT * FROM t WHERE note = 'drop table x'", true},
		{"string contains comment", "SELECT '-- not comment' AS v", true},
		{"quoted identifier", "SELECT `delete_flag` FROM t", true},
		{"case end", "SELECT CASE WHEN a=1 THEN 'x' END FROM t", true},
		{"comment then select", "/* 说明 */ SELECT * FROM t", true},
		{"line comment then select", "-- 说明\nSELECT * FROM t", true},

		// —— 写语句：拒绝 ——
		{"insert", "INSERT INTO t VALUES (1)", false},
		{"update", "UPDATE t SET a = 1", false},
		{"delete", "DELETE FROM t", false},
		{"drop", "DROP TABLE t", false},
		{"truncate", "TRUNCATE TABLE t", false},
		{"alter", "ALTER TABLE t ADD COLUMN c INT", false},
		{"create", "CREATE TABLE t (id INT)", false},
		{"set", "SET autocommit = 0", false},
		{"use", "USE otherdb", false},
		{"grant", "GRANT SELECT ON t TO u", false},
		{"begin", "BEGIN", false},

		// —— 运维反馈的绕过方式 ——
		{"line comment bypass", "-- 这是注释\nDELETE FROM t", false},
		{"hash comment bypass", "# 注释\nDROP TABLE t", false},
		{"block comment bypass", "/* 注释 */ UPDATE t SET a=1", false},
		{"nested block comment", "/* 外层 /* 内层 */ */ DELETE FROM t", false},
		{"newline prefix bypass", "\n\n\t  DELETE FROM t", false},
		{"comment inside statement", "DELETE /* 注释 */ FROM t", false},
		{"multi statement smuggle", "SELECT 1; DROP TABLE t", false},
		{"multi statement smuggle 2", "SELECT * FROM t;  -- x\n DELETE FROM t", false},
		{"select into outfile", "SELECT * FROM t INTO OUTFILE '/tmp/x'", false},
		{"select into table", "SELECT * INTO newt FROM t", false},
		{"with delete cte", "WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x", false},
		{"with update cte", "WITH x AS (UPDATE t SET a=1 RETURNING *) SELECT * FROM x", false},
		{"explain analyze delete", "EXPLAIN ANALYZE DELETE FROM t", false},
		{"pragma write", "PRAGMA journal_mode(WAL)", false},
		{"pragma assign", "PRAGMA user_version = 3", false},
		{"pragma writable_schema", "PRAGMA writable_schema = ON", false},

		// —— 边界 ——
		{"empty", "", false},
		{"only comment", "/* 只有注释 */", false},
		{"only semicolons", ";;;", false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			allowed, reason := CheckReadOnlySQL(c.sql)
			if allowed != c.allowed {
				t.Errorf("CheckReadOnlySQL(%q) = %v (reason: %s), want %v",
					c.sql, allowed, reason, c.allowed)
			}
		})
	}
}
