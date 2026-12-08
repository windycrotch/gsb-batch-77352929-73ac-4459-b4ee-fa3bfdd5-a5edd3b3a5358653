
build:
	GOEXPERIMENT=greenteagc go build -ldflags="-s -w" -o mcp-server

test:
	go test ./internal/... -count=1 -timeout 180s
