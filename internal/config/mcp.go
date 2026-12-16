// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package config

import (
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"
)

// MCPConfig turns on the read-only MCP endpoint at /mcp. With keys set it is private: every request
// needs one. With none it is public.
type MCPConfig struct {
	Enabled bool           `yaml:"enabled"`
	Keys    []MCPKeyConfig `yaml:"keys"`
	// AllowedOrigins are extra browser origins (scheme://host[:port]) that may call /mcp. Requests
	// without an Origin header, and ones from this server's own web host, are always allowed.
	AllowedOrigins []string `yaml:"allowed_origins"`
	// RequestsPerMinute is the budget per client address; unset is 120. A request costs one and so
	// does every lookup it makes. A key may set its own.
	RequestsPerMinute int `yaml:"requests_per_minute"`
	// MaxConcurrent is how many tool calls run at once across all clients; unset is 16.
	MaxConcurrent int `yaml:"max_concurrent"`
	// MaxConcurrentPerClient is how many one client may run at once; unset is 8, enough for an
	// assistant that makes several calls in parallel.
	MaxConcurrentPerClient int                    `yaml:"max_concurrent_per_client"`
	Subscriptions          MCPSubscriptionsConfig `yaml:"subscriptions"`
	// Progress enables SSE tool responses and progress notifications for requesting clients.
	// Off by default to preserve JSON-only client compatibility.
	Progress bool `yaml:"progress"`
	// Environment-only secret shared by replicas of the same deployment.
	ChoiceSigningKey string `yaml:"-" json:"-"`
}

// MCPKeyConfig is one named caller in private mode.
type MCPKeyConfig struct {
	Name string `yaml:"name"`
	Key  string `yaml:"key"`
	// RequestsPerMinute overrides mcp.requests_per_minute for this key; counted per key, not per address.
	RequestsPerMinute int `yaml:"requests_per_minute"`
}

// MCPSubscriptionsConfig bounds the long-lived change streams.
type MCPSubscriptionsConfig struct {
	Enabled *bool `yaml:"enabled"` // nil = true
	// Traffic also reports packet and channel changes; off by default because busy servers see a lot of them.
	Traffic             bool     `yaml:"traffic"`
	MaxStreams          int      `yaml:"max_streams"`            // default 64
	MaxStreamsPerClient int      `yaml:"max_streams_per_client"` // default 4
	MaxDuration         duration `yaml:"max_duration"`           // default 30m
	Debounce            duration `yaml:"debounce"`               // default 500ms
}

// ResolvedMCPKey is one validated key.
type ResolvedMCPKey struct {
	Name              string
	Key               string
	RequestsPerMinute int
}

// ResolvedMCP is MCPConfig with defaults applied.
type ResolvedMCP struct {
	Enabled                bool
	Keys                   []ResolvedMCPKey
	AllowedOrigins         []string
	RequestsPerMinute      int
	MaxConcurrent          int
	MaxConcurrentPerClient int
	Subscriptions          bool
	Progress               bool
	ChoiceSigningKey       *[32]byte `json:"-"`
	Traffic                bool
	MaxStreams             int
	MaxStreamsPerClient    int
	MaxStreamDuration      time.Duration
	Debounce               time.Duration
}

// Private reports whether a key is required.
func (r ResolvedMCP) Private() bool { return len(r.Keys) > 0 }

const minMCPKeyLength = 32

var mcpKeyName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// Resolve validates the section and fills defaults. A disabled section still validates, so a typo
// shows up before someone turns it on.
func (m MCPConfig) Resolve() (ResolvedMCP, error) {
	r := ResolvedMCP{
		Enabled:                m.Enabled,
		RequestsPerMinute:      m.RequestsPerMinute,
		MaxConcurrent:          m.MaxConcurrent,
		MaxConcurrentPerClient: m.MaxConcurrentPerClient,
		Subscriptions:          m.Subscriptions.Enabled == nil || *m.Subscriptions.Enabled,
		Progress:               m.Progress,
		Traffic:                m.Subscriptions.Traffic,
		MaxStreams:             m.Subscriptions.MaxStreams,
		MaxStreamsPerClient:    m.Subscriptions.MaxStreamsPerClient,
		MaxStreamDuration:      m.Subscriptions.MaxDuration.Duration,
		Debounce:               m.Subscriptions.Debounce.Duration,
	}
	if m.ChoiceSigningKey != "" {
		key, err := hex.DecodeString(m.ChoiceSigningKey)
		if err != nil || len(key) != 32 {
			return ResolvedMCP{}, fmt.Errorf("BEACON_MCP_CHOICE_SIGNING_KEY must be 64 hexadecimal characters (32 random bytes)")
		}
		r.ChoiceSigningKey = new([32]byte)
		copy(r.ChoiceSigningKey[:], key)
		if *r.ChoiceSigningKey == ([32]byte{}) {
			return ResolvedMCP{}, fmt.Errorf("BEACON_MCP_CHOICE_SIGNING_KEY must not be all zeroes")
		}
	}
	def := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	def(&r.RequestsPerMinute, 120)
	def(&r.MaxConcurrent, 16)
	def(&r.MaxConcurrentPerClient, 8)
	def(&r.MaxStreams, 64)
	def(&r.MaxStreamsPerClient, 4)
	if r.MaxStreamDuration == 0 {
		r.MaxStreamDuration = 30 * time.Minute
	}
	if r.Debounce == 0 {
		r.Debounce = 500 * time.Millisecond
	}
	for name, v := range map[string]int{
		"mcp.requests_per_minute": r.RequestsPerMinute, "mcp.max_concurrent": r.MaxConcurrent,
		"mcp.max_concurrent_per_client": r.MaxConcurrentPerClient, "mcp.subscriptions.max_streams": r.MaxStreams,
		"mcp.subscriptions.max_streams_per_client": r.MaxStreamsPerClient,
	} {
		if v < 1 || v > 100000 {
			return ResolvedMCP{}, fmt.Errorf("%s must be between 1 and 100000", name)
		}
	}
	if r.MaxStreamDuration < time.Minute || r.MaxStreamDuration > 24*time.Hour {
		return ResolvedMCP{}, fmt.Errorf("mcp.subscriptions.max_duration must be between 1m and 24h")
	}
	if r.Debounce < 0 || r.Debounce > 10*time.Second {
		return ResolvedMCP{}, fmt.Errorf("mcp.subscriptions.debounce must be between 0 and 10s")
	}
	names, keys := map[string]bool{}, map[string]bool{}
	for i, k := range m.Keys {
		key := strings.TrimSpace(k.Key)
		switch {
		case !mcpKeyName.MatchString(k.Name):
			return ResolvedMCP{}, fmt.Errorf("mcp.keys[%d].name must be 1-32 of a-z, 0-9, - and _", i)
		case names[k.Name]:
			return ResolvedMCP{}, fmt.Errorf("mcp.keys: name %q is used twice", k.Name)
		case strings.IndexFunc(key, unicode.IsSpace) >= 0:
			return ResolvedMCP{}, fmt.Errorf("mcp.keys[%d] (%s): key must not contain whitespace", i, k.Name)
		case len(key) < minMCPKeyLength:
			return ResolvedMCP{}, fmt.Errorf("mcp.keys[%d] (%s): key must be at least %d characters", i, k.Name, minMCPKeyLength)
		case keys[key]:
			return ResolvedMCP{}, fmt.Errorf("mcp.keys[%d] (%s): key is already used by another entry", i, k.Name)
		case k.RequestsPerMinute < 0 || k.RequestsPerMinute > 100000:
			return ResolvedMCP{}, fmt.Errorf("mcp.keys[%d] (%s): requests_per_minute must be between 0 and 100000", i, k.Name)
		}
		names[k.Name], keys[key] = true, true
		rpm := k.RequestsPerMinute
		if rpm == 0 {
			rpm = r.RequestsPerMinute
		}
		r.Keys = append(r.Keys, ResolvedMCPKey{Name: k.Name, Key: key, RequestsPerMinute: rpm})
	}
	for i, o := range m.AllowedOrigins {
		o = strings.TrimRight(strings.TrimSpace(o), "/")
		if !strings.HasPrefix(o, "https://") && !strings.HasPrefix(o, "http://") || strings.ContainsAny(o[strings.Index(o, "://")+3:], "/?#") {
			return ResolvedMCP{}, fmt.Errorf("mcp.allowed_origins[%d] must be scheme://host[:port] with no path", i)
		}
		r.AllowedOrigins = append(r.AllowedOrigins, strings.ToLower(o))
	}
	return r, nil
}

// applyEnvKeys adds keys from BEACON_MCP_KEYS ("name:key,name:key"), so secrets can stay out of the
// YAML file. A name already in the file takes the environment's key and keeps its other settings.
func (m *MCPConfig) applyEnvKeys(env string) error {
	for _, part := range strings.Split(env, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, key, ok := strings.Cut(part, ":")
		if !ok || strings.TrimSpace(name) == "" || strings.TrimSpace(key) == "" {
			return fmt.Errorf("BEACON_MCP_KEYS must be name:key pairs separated by commas")
		}
		name, key = strings.TrimSpace(name), strings.TrimSpace(key)
		replaced := false
		for i := range m.Keys {
			if m.Keys[i].Name == name {
				m.Keys[i].Key, replaced = key, true
			}
		}
		if !replaced {
			m.Keys = append(m.Keys, MCPKeyConfig{Name: name, Key: key})
		}
	}
	return nil
}
