package mcp

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"ai-mcp/internal/consts"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/database/gredis"

	// 测试进程内注册驱动（main.go 的 import 不包含在测试二进制中）
	_ "github.com/gogf/gf/contrib/drivers/mysql/v2"
	_ "github.com/gogf/gf/contrib/drivers/sqlite/v2"
	_ "github.com/gogf/gf/contrib/nosql/redis/v2"
)

var (
	testRedisSrv *fakeRedisServer
	testDbDir    string
	testDbFile   string
)

// TestMain 搭建本地假 Redis（自造 RESP 服务端）与假数据库（sqlite 临时文件），
// 验收不依赖任何真实外部服务。
func TestMain(m *testing.M) {
	// 假 Redis
	testRedisSrv = newFakeRedisServer()
	gredis.SetConfig(&gredis.Config{
		Address:         testRedisSrv.addr(),
		Protocol:        2, // 假 Redis 只实现 RESP2
		DialTimeout:     2 * time.Second,
		ReadTimeout:     2 * time.Second,
		WriteTimeout:    2 * time.Second,
		WaitTimeout:     2 * time.Second,
		IdleTimeout:     5 * time.Second,
		MaxConnLifetime: 30 * time.Second,
	})

	// 假数据库（sqlite 临时文件）
	testDbDir, _ = os.MkdirTemp("", "aimcp-test-")
	testDbFile = filepath.Join(testDbDir, "test.db")
	_ = gdb.SetConfigGroup("default", gdb.ConfigGroup{
		{Type: "sqlite", Name: testDbFile},
	})
	// 工具经 dbInstance 访问数据库；测试替换为 gdb.Instance，
	// 使 gdb.SetConfigGroup 的配置切换立即生效（gins 缓存不可失效）。
	dbInstance = func() (gdb.DB, error) { return gdb.Instance() }

	code := m.Run()
	testRedisSrv.close()
	_ = os.RemoveAll(testDbDir)
	os.Exit(code)
}

// constsDbReadonly 读取当前只读配置。
func constsDbReadonly() bool {
	return consts.Config != nil && consts.Config.DbConfig != nil && consts.Config.DbConfig.Readonly
}

// setConstsDbReadonly 设置只读配置。
func setConstsDbReadonly(on bool) {
	if consts.Config == nil || consts.Config.DbConfig == nil {
		panic("consts.Config not initialized")
	}
	consts.Config.DbConfig.Readonly = on
}

// useMysqlDeadEnd 把默认数据库组切到不可达端点，返回恢复函数。
// gdb 的 SetConfigGroup 会清空实例缓存，因此切换立即生效。
func useMysqlDeadEnd() func() {
	_ = gdb.SetConfigGroup("default", gdb.ConfigGroup{
		{Type: "mysql", Host: "127.0.0.1", Port: "1", User: "x", Pass: "x", Name: "x"},
	})
	return func() {
		_ = gdb.SetConfigGroup("default", gdb.ConfigGroup{
			{Type: "sqlite", Name: testDbFile},
		})
	}
}

// redisDownSwitch 控制假 Redis 模拟故障。
type redisDownSwitch struct{}

func (redisDownSwitch) set(down bool) { testRedisSrv.setDown(down) }

var redisDown redisDownSwitch

// waitRedisRecovered 等待 Redis 连接池从故障中恢复（故障期间池内连接可能已坏）。
func waitRedisRecovered() {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := gredis.Instance().Do(consts.Ctx, "PING"); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}
