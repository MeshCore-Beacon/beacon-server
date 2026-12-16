// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package config

import (
	"strings"
	"testing"
	"time"
)

func TestMCPResolveDefaults(t *testing.T) {
	r, err := MCPConfig{}.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if r.Enabled || r.Private() || r.RequestsPerMinute != 120 || r.MaxConcurrent != 16 || r.MaxConcurrentPerClient != 8 ||
		!r.Subscriptions || r.Traffic || r.MaxStreams != 64 || r.MaxStreamsPerClient != 4 || r.MaxStreamDuration != 30*time.Minute || r.Debounce != 500*time.Millisecond {
		t.Errorf("defaults: %+v", r)
	}
}

func TestMCPResolveKeys(t *testing.T) {
	good := strings.Repeat("k", 32)
	r, err := MCPConfig{RequestsPerMinute: 30, Keys: []MCPKeyConfig{{Name: "bot", Key: " " + good + " ", RequestsPerMinute: 600}, {Name: "ops", Key: strings.Repeat("j", 40)}}}.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Private() || r.Keys[0].Key != good || r.Keys[0].RequestsPerMinute != 600 || r.Keys[1].RequestsPerMinute != 30 {
		t.Errorf("keys: %+v", r.Keys)
	}
	bad := map[string]MCPConfig{
		"short key":      {Keys: []MCPKeyConfig{{Name: "bot", Key: "changeme"}}},
		"placeholder":    {Keys: []MCPKeyConfig{{Name: "bot", Key: "..."}}},
		"spaces in key":  {Keys: []MCPKeyConfig{{Name: "bot", Key: strings.Repeat("k", 20) + " " + strings.Repeat("k", 20)}}},
		"no name":        {Keys: []MCPKeyConfig{{Key: good}}},
		"bad name":       {Keys: []MCPKeyConfig{{Name: "Bot One", Key: good}}},
		"repeated name":  {Keys: []MCPKeyConfig{{Name: "bot", Key: good}, {Name: "bot", Key: strings.Repeat("j", 32)}}},
		"repeated key":   {Keys: []MCPKeyConfig{{Name: "a", Key: good}, {Name: "b", Key: good}}},
		"origin path":    {AllowedOrigins: []string{"https://example.org/app"}},
		"origin scheme":  {AllowedOrigins: []string{"example.org"}},
		"zero streams":   {Subscriptions: MCPSubscriptionsConfig{MaxStreams: -1}},
		"long duration":  {Subscriptions: MCPSubscriptionsConfig{MaxDuration: duration{48 * time.Hour}}},
		"negative limit": {RequestsPerMinute: -5},
	}
	for name, c := range bad {
		if _, err := c.Resolve(); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestMCPKeysFromEnv(t *testing.T) {
	m := MCPConfig{Keys: []MCPKeyConfig{{Name: "bot", Key: "from-file", RequestsPerMinute: 600}}}
	if err := m.applyEnvKeys(" bot:" + strings.Repeat("a", 32) + " , ops:" + strings.Repeat("b", 32)); err != nil {
		t.Fatal(err)
	}
	if len(m.Keys) != 2 || m.Keys[0].Key != strings.Repeat("a", 32) || m.Keys[0].RequestsPerMinute != 600 || m.Keys[1].Name != "ops" {
		t.Errorf("keys: %+v", m.Keys)
	}
	for _, bad := range []string{"bot", "bot:", ":key"} {
		if err := (&MCPConfig{}).applyEnvKeys(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
	if err := (&MCPConfig{}).applyEnvKeys(""); err != nil {
		t.Errorf("empty: %v", err)
	}
}

func TestMCPChoiceSigningKeyValidation(t *testing.T) {
	for _, raw := range []string{"abc", "not-a-secret", "0000000000000000000000000000000000000000000000000000000000000000"} {
		if _, err := (MCPConfig{ChoiceSigningKey: raw}).Resolve(); err == nil {
			t.Errorf("accepted invalid signing key")
		}
	}
	cfg, err := (MCPConfig{ChoiceSigningKey: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}).Resolve()
	if err != nil || cfg.ChoiceSigningKey == nil || cfg.ChoiceSigningKey[0] != 1 {
		t.Fatalf("valid signing key was not resolved: %v", err)
	}
}
