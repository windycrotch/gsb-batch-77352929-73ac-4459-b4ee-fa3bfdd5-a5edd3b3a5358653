package consts

import (
	"ai-mcp/internal/model"

	"github.com/gogf/gf/v2/encoding/gjson"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gctx"
)

var (
	Ctx          = gctx.New()
	Logger       = g.Log()
	SystemConfig *gjson.Json
	Config       *model.ConfigData
)

func init() {
	if err := initSystemConfig(); err != nil {
		panic(err)
	}
}

func initSystemConfig() (err error) {
	data, err := g.Cfg().Data(Ctx)
	if err != nil {
		// 无配置文件（如单元测试环境）时使用默认配置，不 panic
		Logger.Warning(Ctx, "未找到配置文件，使用默认配置: "+err.Error())
		Config = defaultConfig()
		err = nil
		return
	}
	SystemConfig = gjson.New(data)
	if err = SystemConfig.Scan(&Config); err != nil {
		return
	}
	fillConfigDefaults()
	return
}

func defaultConfig() *model.ConfigData {
	return &model.ConfigData{
		McpServer: &model.McpServerConfig{
			Address:            "127.0.0.1:18232",
			ToolTimeoutSeconds: 30,
		},
		DbConfig: &model.DbConfig{},
	}
}

// fillConfigDefaults 补齐缺失的配置段，避免空指针。
func fillConfigDefaults() {
	if Config == nil {
		Config = defaultConfig()
		return
	}
	if Config.McpServer == nil {
		Config.McpServer = &model.McpServerConfig{Address: "127.0.0.1:18232"}
	}
	if Config.McpServer.Address == "" {
		Config.McpServer.Address = "127.0.0.1:18232"
	}
	if Config.McpServer.ToolTimeoutSeconds <= 0 {
		Config.McpServer.ToolTimeoutSeconds = 30
	}
	if Config.DbConfig == nil {
		Config.DbConfig = &model.DbConfig{}
	}
}
