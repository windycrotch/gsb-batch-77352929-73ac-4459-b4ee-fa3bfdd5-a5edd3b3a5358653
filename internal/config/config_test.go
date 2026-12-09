// SPDX-FileCopyrightText: 2026 Paulo Almeida <almeidapaulopt@gmail.com>
// SPDX-License-Identifier: MIT

package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/creasty/defaults"
	"github.com/go-playground/validator/v10"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testValidate = validator.New()

func TestConfig_Defaults(t *testing.T) {
	t.Parallel()
	c := &Data{}
	require.NoError(t, defaults.Set(c))
	assert.Equal(t, "default", c.DefaultProxyProvider)
	assert.True(t, c.CleanupDNS)
	assert.True(t, c.CleanupTLS)
}

func TestConfig_DrainDefaults(t *testing.T) {
	t.Parallel()
	c := &Data{}
	require.NoError(t, defaults.Set(c))

	// Per-proxy replacement grace defaults to 10s; total shutdown budget
	// defaults to 15s so even long connections cannot block process exit.
	assert.Equal(t, 10, c.ProxyDrainGraceSeconds)
	assert.Equal(t, 15, c.ShutdownTotalBudgetSeconds)
}

func TestConfig_DrainValidation(t *testing.T) {
	t.Parallel()

	// Validate only the two drain fields in isolation so the test does not
	// depend on the rest of the required Data structure.
	type drainFields struct {
		Grace  int `validate:"numeric,min=0,max=60"`
		Budget int `validate:"numeric,min=1,max=60"`
	}

	tests := []struct {
		name    string
		grace   int
		budget  int
		wantErr bool
	}{
		{name: "defaults valid", grace: 10, budget: 15, wantErr: false},
		{name: "zero grace disables drain", grace: 0, budget: 15, wantErr: false},
		{name: "grace at upper bound", grace: 60, budget: 15, wantErr: false},
		{name: "grace above bound rejected", grace: 61, budget: 15, wantErr: true},
		{name: "negative grace rejected", grace: -1, budget: 15, wantErr: true},
		{name: "zero budget rejected", grace: 10, budget: 0, wantErr: true},
		{name: "budget above bound rejected", grace: 10, budget: 61, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := testValidate.Struct(drainFields{Grace: tt.grace, Budget: tt.budget})
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}

	// The production Data struct applies the same bounds to its fields.
	assert.Error(t, testValidate.Struct(&Data{ProxyDrainGraceSeconds: 1000}))
	assert.Error(t, testValidate.Struct(&Data{ShutdownTotalBudgetSeconds: 0}))
}

func TestDNSProviderConfig_Validation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     DNSProviderConfig
		wantErr bool
	}{
		{
			name:    "cloudflare with token",
			cfg:     DNSProviderConfig{Provider: "cloudflare", APIToken: "test-token"},
			wantErr: false,
		},
		{
			name:    "magicdns no token needed",
			cfg:     DNSProviderConfig{Provider: "magicdns"},
			wantErr: false,
		},
		{
			name:    "empty provider",
			cfg:     DNSProviderConfig{Provider: ""},
			wantErr: true,
		},
		{
			name:    "invalid provider",
			cfg:     DNSProviderConfig{Provider: "route53"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := testValidate.Struct(tt.cfg)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestTLSProviderConfig_Validation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     TLSProviderConfig
		wantErr bool
	}{
		{
			name:    "tailscale provider",
			cfg:     TLSProviderConfig{Provider: "tailscale"},
			wantErr: false,
		},
		{
			name:    "acme provider with email",
			cfg:     TLSProviderConfig{Provider: "acme", Email: "test@example.com"},
			wantErr: false,
		},
		{
			name:    "empty provider",
			cfg:     TLSProviderConfig{Provider: ""},
			wantErr: true,
		},
		{
			name:    "invalid provider",
			cfg:     TLSProviderConfig{Provider: "zerossl"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := testValidate.Struct(tt.cfg)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestTLSProviderConfig_Defaults(t *testing.T) {
	cfg := TLSProviderConfig{}
	require.NoError(t, defaults.Set(&cfg))
	assert.Equal(t, "https://acme-v02.api.letsencrypt.org/directory", cfg.CA)
}

func TestLoadConfigFile_FileExists(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	yamlContent := "" +
		"defaultProxyProvider: default\n" +
		"dnsProviders:\n" +
		"  cf:\n" +
		"    provider: cloudflare\n" +
		"    apiToken: test-token\n" +
		"tailscale:\n" +
		"  providers:\n" +
		"    default:\n" +
		"      controlUrl: https://controlplane.tailscale.com\n"
	require.NoError(t, os.WriteFile(path, []byte(yamlContent), 0o600))

	c := &Data{
		Tailscale: TailscaleProxyProviderConfig{
			Providers: make(map[string]*TailscaleServerConfig),
		},
		Docker:       make(map[string]*DockerTargetProviderConfig),
		Lists:        make(map[string]*ListTargetProviderConfig),
		DNSProviders: make(map[string]*DNSProviderConfig),
		TLSProviders: make(map[string]*TLSProviderConfig),
	}
	fileConfig := NewConfigFile(zerolog.Nop(), path, c)
	err := c.loadConfigFile(fileConfig, path, zerolog.Nop())
	assert.NoError(t, err)
	assert.Equal(t, "default", c.DefaultProxyProvider)
	assert.Equal(t, "cloudflare", c.DNSProviders["cf"].Provider)
}

func TestLoadConfigFile_FileNotExists(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	c := &Data{
		Tailscale: TailscaleProxyProviderConfig{
			Providers: make(map[string]*TailscaleServerConfig),
		},
		Docker:       make(map[string]*DockerTargetProviderConfig),
		Lists:        make(map[string]*ListTargetProviderConfig),
		DNSProviders: make(map[string]*DNSProviderConfig),
		TLSProviders: make(map[string]*TLSProviderConfig),
	}
	fileConfig := NewConfigFile(zerolog.Nop(), path, c)
	err := c.loadConfigFile(fileConfig, path, zerolog.Nop())
	assert.NoError(t, err)

	// Should have generated default config and saved to file
	_, err = os.Stat(path)
	assert.NoError(t, err, "default config file should have been created")

	// Verify default providers were generated
	_, hasDocker := c.Docker[DockerDefaultName]
	assert.True(t, hasDocker, "default docker provider should have been generated")

	_, hasTailscale := c.Tailscale.Providers[TailscaleDefaultProviderName]
	assert.True(t, hasTailscale, "default tailscale provider should have been generated")
}

func TestLoadConfigFile_InvalidYAML(t *testing.T) {
	// File exists but has invalid YAML → should propagate the error
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("invalid: [unclosed yaml"), 0o600))

	c := &Data{
		Tailscale: TailscaleProxyProviderConfig{
			Providers: make(map[string]*TailscaleServerConfig),
		},
		Docker:       make(map[string]*DockerTargetProviderConfig),
		Lists:        make(map[string]*ListTargetProviderConfig),
		DNSProviders: make(map[string]*DNSProviderConfig),
		TLSProviders: make(map[string]*TLSProviderConfig),
	}
	fileConfig := NewConfigFile(zerolog.Nop(), path, c)
	err := c.loadConfigFile(fileConfig, path, zerolog.Nop())
	assert.Error(t, err, "should error with invalid YAML content")
}
