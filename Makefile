STEAMPIPE_INSTALL_DIR ?= ~/.steampipe
BUILD_TAGS = netgo
install:
	go build -o $(STEAMPIPE_INSTALL_DIR)/plugins/hub.steampipe.io/plugins/turbot/digitalocean@latest/steampipe-plugin-digitalocean.plugin -tags "${BUILD_TAGS}" *.go

# Unit tests for the pagination engine (no network, deterministic).
test:
	go test ./digitalocean/ -count=1

# Repeatable local acceptance harness against a simulated upstream: timings,
# memory, retries and cancellation. Requires no DigitalOcean account.
acceptance:
	go test -tags acceptance ./digitalocean/ -count=1 -v

.PHONY: install test acceptance
