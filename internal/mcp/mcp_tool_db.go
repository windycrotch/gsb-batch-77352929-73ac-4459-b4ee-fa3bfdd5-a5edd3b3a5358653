package mcp

import (
	"ai-mcp/internal/consts"
	"ai-mcp/utility"
	"context"
	"fmt"
	"strings"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/mark3labs/mcp-go/mcp"
)

// dbInstance 返回默认数据库实例。
// 包级变量便于测试替换：g.DB() 经 gins 缓存且不可失效，
// 测试改用 gdb.Instance（gdb.SetConfigGroup 会清空其缓存）。
var dbInstance = func() (gdb.DB, error) {
	return g.DB(), nil
}

// ExecSql 执行SQL
func (s *sMcpTool) ExecSql(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	sql := request.GetString("sql", "")
	if sql == "" {
		return errResult(CodeInvalidArgument, "sql is required"), nil
	}

	// 只读模式准入：任何会改动数据的语句在真正执行前被拒绝，
	// 拒绝结果（READONLY_REJECTED）与执行失败（EXECUTION_FAILED）可区分。
	if consts.Config.DbConfig != nil && consts.Config.DbConfig.Readonly {
		if allowed, reason := CheckReadOnlySQL(sql); !allowed {
			consts.Logger.Warningf(ctx, "只读模式拒绝 SQL: %s, 原因: %s", sql, reason)
			return errResult(CodeRejectedReadonly, "只读模式拒绝执行（语句未执行）: "+reason), nil
		}
	}

	// 单次调用时限，超时自动取消，释放数据库连接
	ctxTimeout, cancel := toolTimeoutCtx(ctx)
	defer cancel()

	db, derr := dbInstance()
	if derr != nil {
		consts.Logger.Error(ctx, "数据库实例获取失败: "+derr.Error())
		return errResult(CodeBackendDown, "数据库不可用: "+derr.Error()), nil
	}

	sqlOut, qerr := db.Query(ctxTimeout, sql)
	if qerr != nil {
		if code := classifyCtxErr(ctx, ctxTimeout); code != "" {
			return errResult(code, "SQL 调用被终止: "+qerr.Error()), nil
		}
		if isBackendUnavailableErr(qerr) {
			consts.Logger.Error(ctx, "数据库不可用: "+qerr.Error())
			return errResult(CodeBackendDown, "数据库不可用: "+qerr.Error()), nil
		}
		consts.Logger.Error(ctx, "SQL 执行失败: "+qerr.Error())
		return errResult(CodeExecFailed, "SQL 执行失败: "+qerr.Error()), nil
	}

	rows := sqlOut.List()
	mdTable, convErr := utility.ConvertAnyToMarkdownTable(rows)
	if convErr != nil {
		// 执行成功但无返回行
		return okResult(g.Map{"rows": rows, "rowCount": len(rows)}), nil
	}
	return okResult(g.Map{"table": mdTable, "rows": rows, "rowCount": len(rows)}), nil
}

// GetDatabaseInfo 获取数据库信息
func (s *sMcpTool) GetDatabaseInfo(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	dbname := request.GetString("dbname", "")

	// 获取数据库配置信息
	dbConfig := g.DB(dbname).GetConfig()
	if dbConfig == nil {
		return errResult(CodeInvalidArgument, "无法获取数据库配置: "+dbname), nil
	}

	// 构建数据库信息
	dbInfo := g.Map{
		"databaseType": dbConfig.Type,
		"host":         extractHostFromLink(dbConfig.Link),
		"port":         extractPortFromLink(dbConfig.Link),
		"databaseName": extractDatabaseNameFromLink(dbConfig.Link),
		"username":     extractUsernameFromLink(dbConfig.Link),
		"prefix":       dbConfig.Prefix,
		"createdAt":    dbConfig.CreatedAt,
		"updatedAt":    dbConfig.UpdatedAt,
		"debug":        dbConfig.Debug,
	}

	// 单次调用时限
	ctxTimeout, cancel := toolTimeoutCtx(ctx)
	defer cancel()

	db, derr := dbInstance()
	if derr != nil {
		return errResult(CodeBackendDown, "数据库不可用: "+derr.Error()), nil
	}

	// 测试连接并获取数据库版本信息
	versionQuery := getVersionQuery(dbConfig.Type)
	if versionQuery != "" {
		sqlOut, queryErr := db.Query(ctxTimeout, versionQuery)
		if queryErr == nil && sqlOut != nil && len(sqlOut.List()) > 0 {
			versionInfo := sqlOut.List()[0]
			dbInfo["version"] = versionInfo
		} else if queryErr != nil && isBackendUnavailableErr(queryErr) {
			return errResult(CodeBackendDown, "数据库不可用: "+queryErr.Error()), nil
		}
	}

	// 获取数据库大小（如果支持）
	sizeQuery := getSizeQuery(dbConfig.Type, dbname)
	if sizeQuery != "" {
		sqlOut, queryErr := db.Query(ctxTimeout, sizeQuery)
		if queryErr == nil && sqlOut != nil && len(sqlOut.List()) > 0 {
			sizeInfo := sqlOut.List()[0]
			dbInfo["databaseSize"] = sizeInfo
		}
	}

	return okResult(dbInfo), nil
}

// 从连接字符串中提取主机地址
func extractHostFromLink(link string) string {
	// 简单的解析，实际项目中可能需要更复杂的解析
	// 格式通常是: user:pass@tcp(host:port)/dbname?params
	if link == "" {
		return ""
	}

	// 查找 tcp( 和 ) 之间的内容
	start := strings.Index(link, "tcp(")
	if start == -1 {
		return ""
	}
	start += 4 // 跳过 "tcp("

	end := strings.Index(link[start:], ")")
	if end == -1 {
		return ""
	}

	hostPort := link[start : start+end]
	// 分离主机和端口
	parts := strings.Split(hostPort, ":")
	if len(parts) > 0 {
		return parts[0]
	}
	return hostPort
}

// 从连接字符串中提取端口
func extractPortFromLink(link string) string {
	if link == "" {
		return ""
	}

	start := strings.Index(link, "tcp(")
	if start == -1 {
		return ""
	}
	start += 4

	end := strings.Index(link[start:], ")")
	if end == -1 {
		return ""
	}

	hostPort := link[start : start+end]
	parts := strings.Split(hostPort, ":")
	if len(parts) > 1 {
		return parts[1]
	}
	return ""
}

// 从连接字符串中提取数据库名称
func extractDatabaseNameFromLink(link string) string {
	if link == "" {
		return ""
	}

	// 查找最后一个 / 之后的内容
	lastSlash := strings.LastIndex(link, "/")
	if lastSlash == -1 {
		return ""
	}

	dbPart := link[lastSlash+1:]
	// 移除查询参数
	questionMark := strings.Index(dbPart, "?")
	if questionMark != -1 {
		dbPart = dbPart[:questionMark]
	}

	return dbPart
}

// 从连接字符串中提取用户名
func extractUsernameFromLink(link string) string {
	if link == "" {
		return ""
	}

	// 查找 @ 之前的内容
	atIndex := strings.Index(link, "@")
	if atIndex == -1 {
		return ""
	}

	userPass := link[:atIndex]
	// 分离用户名和密码
	colonIndex := strings.Index(userPass, ":")
	if colonIndex != -1 {
		return userPass[:colonIndex]
	}
	return userPass
}

// 根据数据库类型获取版本查询语句
func getVersionQuery(dbType string) string {
	switch dbType {
	case "mysql":
		return "SELECT VERSION() as version"
	case "postgresql", "postgres":
		return "SELECT version() as version"
	case "sqlite":
		return "SELECT sqlite_version() as version"
	case "mssql", "sqlserver":
		return "SELECT @@VERSION as version"
	default:
		return ""
	}
}

// 根据数据库类型获取大小查询语句
func getSizeQuery(dbType, dbname string) string {
	switch dbType {
	case "mysql":
		return fmt.Sprintf("SELECT ROUND(SUM(data_length + index_length) / 1024 / 1024, 2) AS 'Size (MB)' FROM information_schema.tables WHERE table_schema = '%s'", dbname)
	case "postgresql", "postgres":
		return fmt.Sprintf("SELECT pg_size_pretty(pg_database_size('%s')) as size", dbname)
	case "sqlite":
		return "SELECT page_count * page_size as size FROM pragma_page_count(), pragma_page_size()"
	default:
		return ""
	}
}
