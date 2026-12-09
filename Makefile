dev:			 ## Run the api in dev mode with hot reload
	go tool gow run ./cmd/api/main.go

lint:        ## Run linters and fix code, when possible (golangci-lint)
	go tool golangci-lint run --show-stats --fix

format: ##@ format lines of code to respect 100 characters
	go tool golines --no-reformat-tags -m 100 -w ./


crd:
	go tool controller-gen \
        	crd:crdVersions=v1 \
        	paths=./k8s/api/... \
        	output:crd:dir=./config/crd

generate:
	hack/generate-code.sh

test: ## Run the simulated-chain test suite (no real cluster credentials needed)
	go test ./... -count=1 -timeout 300s

test-race: ## Run the concurrent-login convergence tests under the race detector
	go test ./internal/services/auth/... ./internal/services/k8s/ldapgroupbindings/... \
		-race -count=2 -timeout 300s

bench: ## Run the login latency/allocation benchmark
	go test ./internal/services/auth/... -run '^$$' -bench Login -benchtime=100x -count=3

.PHONY: crd generate test test-race bench