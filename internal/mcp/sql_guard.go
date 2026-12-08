package mcp

import (
	"fmt"
	"strings"
)

// sql_guard.go 只读模式的 SQL 准入闸门。
//
// 旧的实现只对「去掉首尾空格并转大写后的整串」做前缀匹配，
// 因此 `-- 注释\nDELETE ...`、`/* 注释 */ UPDATE ...`、多语句
// `SELECT 1; DROP TABLE t` 等都能绕过。这里改为先做词法分析：
// 剥掉所有注释（--、#、/* */）与字符串/标识符字面量（'、"、`），
// 再按分号切分语句，对每一条语句独立做准入判断。

// readOnlyFirstKeywords 只读模式下允许作为语句首关键字的白名单。
var readOnlyFirstKeywords = map[string]bool{
	"SELECT":   true,
	"SHOW":     true,
	"DESCRIBE": true,
	"DESC":     true,
	"EXPLAIN":  true,
	"WITH":     true,
	"VALUES":   true,
	"PRAGMA":   true,
}

// sqlWriteKeywords 会改动数据/结构/会话状态的关键字。
// 只要出现在语句中（词法层面，注释与字符串已剥离）即拒绝。
var sqlWriteKeywords = map[string]bool{
	"INSERT": true, "UPDATE": true, "DELETE": true, "MERGE": true,
	"UPSERT": true, "REPLACE": true, "TRUNCATE": true,
	"DROP": true, "ALTER": true, "CREATE": true, "RENAME": true,
	"GRANT": true, "REVOKE": true,
	"CALL": true, "EXEC": true, "EXECUTE": true, "DO": true,
	"SET": true, "USE": true,
	"LOCK": true, "UNLOCK": true,
	"BEGIN": true, "COMMIT": true, "ROLLBACK": true, "SAVEPOINT": true,
	"START": true, "ABORT": true,
	"VACUUM": true, "ANALYZE": true, "REINDEX": true, "CLUSTER": true,
	"LOAD": true, "IMPORT": true, "INSTALL": true, "HANDLER": true,
	"PREPARE": true, "DEALLOCATE": true,
	// SELECT ... INTO（写文件/建新表/写变量）
	"INTO": true,
}

// writablePragmas 会改动数据库或连接持久状态的 PRAGMA。
var writablePragmas = map[string]bool{
	"JOURNAL_MODE": true, "SYNCHRONOUS": true, "CACHE_SIZE": true,
	"USER_VERSION": true, "APPLICATION_ID": true, "WRITABLE_SCHEMA": true,
	"PAGE_SIZE": true, "AUTO_VACUUM": true, "LOCKING_MODE": true,
	"TEMP_STORE": true, "FOREIGN_KEYS": true, "BUSY_TIMEOUT": true,
	"INCREMENTAL_VACUUM": true, "SECURE_DELETE": true, "READ_UNCOMMITTED": true,
}

// CheckReadOnlySQL 判断 SQL 在只读模式下是否允许执行。
// 返回 allowed=false 时 reason 说明拒绝原因；该判断发生在语句真正执行之前。
func CheckReadOnlySQL(sql string) (allowed bool, reason string) {
	tokens := tokenizeSQL(sql)
	if len(tokens) == 0 {
		return false, "SQL 为空或仅包含注释"
	}

	// 按分号切分为多条语句，每条独立校验（拒绝多语句夹带写操作）。
	var stmt []string
	statements := make([][]string, 0, 1)
	for _, tok := range tokens {
		if tok == ";" {
			if len(stmt) > 0 {
				statements = append(statements, stmt)
				stmt = nil
			}
			continue
		}
		stmt = append(stmt, tok)
	}
	if len(stmt) > 0 {
		statements = append(statements, stmt)
	}
	if len(statements) == 0 {
		return false, "SQL 为空或仅包含注释"
	}

	for i, st := range statements {
		if ok, why := checkSingleStatement(st); !ok {
			if len(statements) > 1 {
				return false, fmt.Sprintf("第 %d 条语句：%s", i+1, why)
			}
			return false, why
		}
	}
	return true, ""
}

// checkSingleStatement 校验单条语句（token 序列，已大写、无注释无字符串）。
func checkSingleStatement(tokens []string) (bool, string) {
	first := tokens[0]
	if !readOnlyFirstKeywords[first] {
		return false, fmt.Sprintf("只读模式仅允许查询类语句，拒绝以 %s 开头的语句", first)
	}

	// PRAGMA 单独处理：只允许只读形式的 PRAGMA。
	if first == "PRAGMA" {
		return checkPragma(tokens)
	}

	// 全语句扫描写操作关键字：
	//  - WITH x AS (DELETE ...)（PostgreSQL 数据修改 CTE）
	//  - EXPLAIN ANALYZE <写语句>（PostgreSQL 会真正执行）
	//  - SELECT ... INTO OUTFILE / INTO 新表
	for _, tok := range tokens {
		if sqlWriteKeywords[tok] {
			return false, fmt.Sprintf("语句包含只读模式禁止的关键字 %s", tok)
		}
	}
	return true, ""
}

// checkPragma 仅允许「无赋值、且非已知可写 PRAGMA」的形式。
func checkPragma(tokens []string) (bool, string) {
	if len(tokens) < 2 {
		return false, "不完整的 PRAGMA 语句"
	}
	name := tokens[1]
	if writablePragmas[name] {
		return false, fmt.Sprintf("PRAGMA %s 会修改数据库状态，只读模式下禁止", name)
	}
	for _, tok := range tokens[2:] {
		if tok == "=" {
			return false, fmt.Sprintf("PRAGMA 赋值形式会修改数据库状态，只读模式下禁止")
		}
		if sqlWriteKeywords[tok] {
			return false, fmt.Sprintf("PRAGMA 包含只读模式禁止的关键字 %s", tok)
		}
	}
	return true, ""
}

// tokenizeSQL 词法分析：返回大写关键字/标识符与标点 token。
// 注释（--、#、/* */）与字符串/引用标识符（'、"、`）被整体剥离，
// 因此注释与换行无法再用于伪装语句首关键字或藏匿写操作。
func tokenizeSQL(sql string) []string {
	var tokens []string
	var word strings.Builder

	flushWord := func() {
		if word.Len() > 0 {
			tokens = append(tokens, strings.ToUpper(word.String()))
			word.Reset()
		}
	}

	i, n := 0, len(sql)
	for i < n {
		c := sql[i]

		// 空白
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\v' {
			flushWord()
			i++
			continue
		}

		// 行注释：-- 与 #
		if (c == '-' && i+1 < n && sql[i+1] == '-') || c == '#' {
			flushWord()
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}

		// 块注释：/* ... */（支持嵌套，PostgreSQL 允许）
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			flushWord()
			depth := 1
			i += 2
			for i < n && depth > 0 {
				if i+1 < n && sql[i] == '/' && sql[i+1] == '*' {
					depth++
					i += 2
				} else if i+1 < n && sql[i] == '*' && sql[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			continue
		}

		// 字符串字面量与引用标识符：整体跳过（内容不参与关键字判断）
		if c == '\'' || c == '"' || c == '`' {
			flushWord()
			quote := c
			i++
			for i < n {
				if sql[i] == '\\' && quote == '\'' && i+1 < n {
					// MySQL 反斜杠转义
					i += 2
					continue
				}
				if sql[i] == quote {
					// 双写引号表示转义（''、""、``）
					if i+1 < n && sql[i+1] == quote {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}

		// 词字符：字母、数字、_、$、@
		if isSQLWordChar(c) {
			word.WriteByte(c)
			i++
			continue
		}

		// 其他单字符标点
		flushWord()
		tokens = append(tokens, string(c))
		i++
	}
	flushWord()
	return tokens
}

func isSQLWordChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' ||
		c >= '0' && c <= '9' || c == '_' || c == '$' || c == '@'
}
