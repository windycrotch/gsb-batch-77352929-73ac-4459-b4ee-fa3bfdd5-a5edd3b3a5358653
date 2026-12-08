// instance.go manages configuration-level concerns of nodepass child-process
// instances: URL generation and configuration updates. The concurrent
// start/stop/restart lifecycle lives in lifecycle.go and is serialized per
// instance by an instanceController.
package master

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/NodePassProject/nodepass/internal/common"
)

// FindInstance retrieves an instance from the master's instance map by ID.
// Returns the instance and a boolean indicating whether it was found.
//
// Performs a thread-safe lookup in the Instances sync.Map. Mutable fields of
// the returned instance must only be accessed through its locked accessors
// (GetStatus, Snapshot, ...) or while holding its mu lock; lifecycle changes
// must be submitted via SubmitAction.
func (m *Master) FindInstance(id string) (*Instance, bool) {
	value, exists := m.Instances.Load(id)
	if !exists {
		return nil, false
	}
	return value.(*Instance), true
}

// ReGenerateAPIKey generates a new API key and notifies all SSE clients.
//
// Generates a new 32-character hexadecimal API key and updates the API key instance.
// Prints the new key to stdout for visibility. Persists the new key to the state file
// and gracefully shuts down all SSE connections, forcing clients to reconnect with
// the new key. This effectively invalidates all existing API keys, requiring clients
// to restart and authenticate with the new key.
//
// Parameters:
//   - instance: The API key instance (usually the special APIKeyID entry)
func (m *Master) ReGenerateAPIKey(instance *Instance) {
	instance.mu.Lock()
	newKey := GenerateAPIKey()
	instance.URL = newKey
	instance.mu.Unlock()
	m.Instances.Store(APIKeyID, instance)
	fmt.Printf("%s  \033[32mINFO\033[0m  API Key regenerated: %v\n", time.Now().Format("2006-01-02 15:04:05.000"), newKey)
	go m.SaveState()
	go m.ShutdownSSEConnections()
}

// EnhanceURL adds master configuration parameters to an instance URL.
// It parses the URL, updates query parameters based on master settings and instance type,
// and returns the enhanced URL string.
//
// If the master has LogLevel configured and the URL doesn't already specify "log",
// adds the master's log level to the query. For server instances with TLS enabled
// (tlsCode != "0"), adds the TLS mode. If TLS mode is "2" (custom certs), adds the
// certificate and key file paths if not already specified. This allows master-wide
// configuration to be injected into instance URLs while respecting explicit URL parameters.
// Server instances also receive the default pool backend if none is configured.
//
// Parameters:
//   - instanceURL: The instance URL to enhance (scheme://[user@]host:port/path?query)
//   - instanceType: The instance type ("server" or "client")
//
// Returns the enhanced URL string, or the original URL if parsing fails.
func (m *Master) EnhanceURL(instanceURL string, instanceType string) string {
	parsedURL, err := url.Parse(instanceURL)
	if err != nil {
		m.Logger.Error("EnhanceURL: invalid URL format: %v", err)
		return instanceURL
	}

	query := parsedURL.Query()

	if m.LogLevel != "" && query.Get("log") == "" {
		query.Set("log", m.LogLevel)
	}

	if instanceType == "server" && m.TLSCode != "0" {
		if query.Get("tls") == "" {
			query.Set("tls", m.TLSCode)
		}

		if m.TLSCode == "2" {
			if m.CrtPath != "" && query.Get("crt") == "" {
				query.Set("crt", m.CrtPath)
			}
			if m.KeyPath != "" && query.Get("key") == "" {
				query.Set("key", m.KeyPath)
			}
		}
	}
	if instanceType == "server" && query.Get("type") == "" {
		query.Set("type", common.DefaultPoolType)
	}

	parsedURL.RawQuery = query.Encode()
	return parsedURL.String()
}

// GenerateConfigURL generates a full configuration URL for an instance.
// It parses the URL, updates query parameters based on master settings and instance type,
// and returns the enhanced URL string.
//
// Similar to EnhanceURL, but also adds sensible default parameters for clients and servers
// if not already specified. For clients, includes DNS TTL, SNI, load balancing strategy,
// pool size, mode, source IP, read timeout, rate limit, connection slots, PROXY protocol,
// blocked protocols, and TCP/UDP enable/disable flags. Servers get DNS TTL, load balancing,
// max pool size, mode, pool backend, source IP, timeouts, rate limits, and protocol settings. Master-level
// TLS and log settings are also applied. This ensures every instance has a complete,
// runnable configuration derived from master defaults and explicit instance parameters.
//
// Parameters:
//   - instance: The instance to generate config for
//
// Returns the full configuration URL string.
func (m *Master) GenerateConfigURL(instance *Instance) string {
	parsedURL, err := url.Parse(instance.URL)
	if err != nil {
		m.Logger.Error("GenerateConfigURL: invalid URL format: %v", err)
		return instance.URL
	}

	query := parsedURL.Query()

	if m.LogLevel != "" && query.Get("log") == "" {
		query.Set("log", m.LogLevel)
	}

	if instance.Type == "server" && m.TLSCode != "0" {
		if query.Get("tls") == "" {
			query.Set("tls", m.TLSCode)
		}

		if m.TLSCode == "2" {
			if m.CrtPath != "" && query.Get("crt") == "" {
				query.Set("crt", m.CrtPath)
			}
			if m.KeyPath != "" && query.Get("key") == "" {
				query.Set("key", m.KeyPath)
			}
		}
	}

	switch instance.Type {
	case "client":
		if query.Get("dns") == "" {
			query.Set("dns", common.DefaultDNSTTL.String())
		}
		if query.Get("sni") == "" {
			query.Set("sni", common.DefaultServerName)
		}
		if query.Get("lbs") == "" {
			query.Set("lbs", common.DefaultLBStrategy)
		}
		if query.Get("min") == "" {
			query.Set("min", strconv.Itoa(common.DefaultMinPool))
		}
		if query.Get("mode") == "" {
			query.Set("mode", common.DefaultRunMode)
		}
		if query.Get("type") == "" {
			query.Set("type", common.DefaultPoolType)
		}
		if query.Get("dial") == "" {
			query.Set("dial", common.DefaultDialerIP)
		}
		if query.Get("read") == "" {
			query.Set("read", common.DefaultReadTimeout.String())
		}
		if query.Get("rate") == "" {
			query.Set("rate", strconv.Itoa(common.DefaultRateLimit))
		}
		if query.Get("slot") == "" {
			query.Set("slot", strconv.Itoa(common.DefaultSlotLimit))
		}
		if query.Get("proxy") == "" {
			query.Set("proxy", common.DefaultProxyProtocol)
		}
		if query.Get("block") == "" {
			query.Set("block", common.DefaultBlockProtocol)
		}
		if query.Get("notcp") == "" {
			query.Set("notcp", common.DefaultTCPStrategy)
		}
		if query.Get("noudp") == "" {
			query.Set("noudp", common.DefaultUDPStrategy)
		}
	case "server":
		if query.Get("dns") == "" {
			query.Set("dns", common.DefaultDNSTTL.String())
		}
		if query.Get("lbs") == "" {
			query.Set("lbs", common.DefaultLBStrategy)
		}
		if query.Get("max") == "" {
			query.Set("max", strconv.Itoa(common.DefaultMaxPool))
		}
		if query.Get("mode") == "" {
			query.Set("mode", common.DefaultRunMode)
		}
		if query.Get("dial") == "" {
			query.Set("dial", common.DefaultDialerIP)
		}
		if query.Get("read") == "" {
			query.Set("read", common.DefaultReadTimeout.String())
		}
		if query.Get("rate") == "" {
			query.Set("rate", strconv.Itoa(common.DefaultRateLimit))
		}
		if query.Get("slot") == "" {
			query.Set("slot", strconv.Itoa(common.DefaultSlotLimit))
		}
		if query.Get("proxy") == "" {
			query.Set("proxy", common.DefaultProxyProtocol)
		}
		if query.Get("block") == "" {
			query.Set("block", common.DefaultBlockProtocol)
		}
		if query.Get("notcp") == "" {
			query.Set("notcp", common.DefaultTCPStrategy)
		}
		if query.Get("noudp") == "" {
			query.Set("noudp", common.DefaultUDPStrategy)
		}
	}

	parsedURL.RawQuery = query.Encode()
	return parsedURL.String()
}

// SetInstanceURL updates an instance's URL configuration with the provided parameters,
// stops the running instance if necessary, and restarts it with the new configuration.
//
// Parses the instance's current URL and applies updates to the URL components or query
// parameters. Supports updating "type" (scheme), "pool" (query type), "password" (auth),
// "tunnel_address", "tunnel_port", "target_address", "target_port", "targets" (path),
// and any query parameters. Query parameter values are replaced or deleted (if empty).
// Validates that the type is "client" or "server". Returns an error if no changes are
// detected. All lifecycle transitions go through the per-instance controller so the
// stop/start sequence cannot interleave with concurrent actions.
//
// Parameters:
//   - instance: The instance to update
//   - updates: Map of field names to new values
//
// Returns an error if the URL is invalid, type is invalid, or no changes detected.
func (m *Master) SetInstanceURL(instance *Instance, updates map[string]string) error {
	instance.mu.Lock()
	parsedURL, err := url.Parse(instance.URL)
	if err != nil {
		instance.mu.Unlock()
		return fmt.Errorf("SetInstanceURL: invalid URL format: %w", err)
	}

	query := parsedURL.Query()

	for key, value := range updates {
		switch key {
		case "type":
			if value != "client" && value != "server" {
				instance.mu.Unlock()
				return fmt.Errorf("SetInstanceURL: invalid type: must be 'client' or 'server'")
			}
			parsedURL.Scheme = value
			instance.Type = value
		case "pool":
			if value == "" {
				query.Del("type")
			} else {
				query.Set("type", value)
			}
		case "password":
			if value == "" {
				parsedURL.User = nil
			} else {
				parsedURL.User = url.User(value)
			}
		case "tunnel_address":
			parsedURL.Host = value + ":" + parsedURL.Port()
		case "tunnel_port":
			parsedURL.Host = parsedURL.Hostname() + ":" + value
		case "target_address", "target_port":
			pathParts := strings.Split(strings.Trim(parsedURL.Path, "/"), ":")
			if key == "target_address" {
				pathParts[0] = value
			} else if len(pathParts) > 1 {
				pathParts[1] = value
			} else {
				pathParts = append(pathParts, value)
			}
			parsedURL.Path = "/" + strings.Join(pathParts, ":")
		case "targets":
			parsedURL.Path = "/" + value
		default:
			if value == "" {
				query.Del(key)
			} else {
				query.Set(key, value)
			}
		}
	}

	parsedURL.RawQuery = query.Encode()
	newURL := parsedURL.String()

	if newURL == instance.URL {
		instance.mu.Unlock()
		return fmt.Errorf("SetInstanceURL: no changes detected")
	}

	wasRunning := instance.Status == "running"
	instance.URL = newURL
	instance.Config = m.GenerateConfigURL(instance)
	instance.Status = "stopped"
	instance.mu.Unlock()

	m.Instances.Store(instance.ID, instance)

	// Serialized through the controller: the stop fully reaps any existing
	// child before the restart spawns the new one, so two processes can never
	// coexist, and a concurrently submitted stop still wins (FIFO).
	if wasRunning {
		if err := m.submit(instance, opStop, true); err != nil {
			return err
		}
		if err := m.submit(instance, opStart, true); err != nil {
			return err
		}
	}

	go func() {
		time.Sleep(BaseDuration)
		m.SaveState()
	}()

	return nil
}
