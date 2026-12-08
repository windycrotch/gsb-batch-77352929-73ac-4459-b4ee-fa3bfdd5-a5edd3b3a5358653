run:
	air

compile:
	echo "Compiling for windows"
	go build -o bin/main-windows-386 main.go

compose:
	docker compose up -d

# Hermetic, repeatable verification of presence/bridge/read fixes.
# Uses only the Go toolchain; starts the real Socket.IO stack in-process.
verify:
	bash scripts/verify/run-verification.sh

verify-quick:
	QUICK=1 bash scripts/verify/run-verification.sh

# Run the three graded probes exactly as specified in the task contract.
probe-roster:
	go test ./socket/... -run TestOnlineRoster -count=5

probe-concurrent:
	go test ./socket/... -run TestRoomBroadcastConcurrent -race -count=3

probe-budget:
	go test ./socket/... -run TestBroadcastBudget -count=3

# Full Docker Compose stack + end-to-end checks (see VERIFICATION.md).
verify-fullstack:
	bash scripts/verify/run-fullstack.sh
