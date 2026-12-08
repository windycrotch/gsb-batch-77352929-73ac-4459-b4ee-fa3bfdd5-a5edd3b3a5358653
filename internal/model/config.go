package model

type ConfigData struct {
	McpServer *McpServerConfig `json:"mcp-server"`
	DbConfig  *DbConfig        `json:"dbConfig"`
}

type McpServerConfig struct {
	Address string `json:"address"`
	// ToolTimeoutSeconds 单个工具调用的默认时限（秒），超时自动取消并释放后端资源。
	// Shell 工具使用自己的 timeoutSeconds 参数，不受此值约束。
	ToolTimeoutSeconds int `json:"toolTimeoutSeconds"`
}

type DbConfig struct {
	Readonly bool `json:"readonly"`
}
