// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package config

import (
	"strings"
	"testing"
)

func TestEnvPublicHosts(t *testing.T) {
	for _, tc := range []struct{ domain, web, api, wantWeb, url string }{
		{"", "", "", "", ""},
		{"Beacon.Example.org", "", "beacon.example.org", "beacon.example.org", "https://beacon.example.org"},
		{"api.example.org", "beacon.example.org", "api.example.org", "beacon.example.org", "https://beacon.example.org"},
		{"https://beacon.example.org/", "", "beacon.example.org", "beacon.example.org", "https://beacon.example.org"},
		{"localhost:5173", "", "localhost:5173", "localhost:5173", "http://localhost:5173"},
		{"127.0.0.1", "", "127.0.0.1", "127.0.0.1", "http://127.0.0.1"},
	} {
		t.Setenv("DOMAIN", tc.domain)
		t.Setenv("WEB_DOMAIN", tc.web)
		h := EnvPublicHosts()
		if h.API != tc.api || h.Web != tc.wantWeb || h.WebURL() != tc.url {
			t.Errorf("DOMAIN=%q WEB_DOMAIN=%q: %+v %q", tc.domain, tc.web, h, h.WebURL())
		}
	}
}

func TestHostOnly(t *testing.T) {
	for in, want := range map[string]string{
		"beacon.example.org": "beacon.example.org", "beacon.example.org:8443": "beacon.example.org",
		"[::1]:8080": "::1", "[::1]": "::1", "": "",
	} {
		if got := HostOnly(in); got != want {
			t.Errorf("HostOnly(%q) = %q, want %q", in, got, want)
		}
	}
}

// The public address comes from the environment; the old key in a config is read only to be reported.
func TestAccountsPublicURLFromEnvironment(t *testing.T) {
	text := `mail:
  host: smtp.example.org
  from: "Beacon <no-reply@example.org>"
accounts:
  mode: local
  public_url: https://old.example.org
`
	t.Setenv("DOMAIN", "")
	t.Setenv("WEB_DOMAIN", "")
	if _, err := loadText(t, text); err == nil || !strings.Contains(err.Error(), "DOMAIN") {
		t.Fatalf("accounts without DOMAIN: %v", err)
	}
	t.Setenv("DOMAIN", "api.example.org")
	t.Setenv("WEB_DOMAIN", "beacon.example.org")
	cfg, err := loadText(t, text)
	if err != nil {
		t.Fatal(err)
	}
	r, err := cfg.Accounts.Resolve("pw")
	if err != nil || r.PublicURL.String() != "https://beacon.example.org" || !r.CookieSecure {
		t.Fatalf("%v %+v", err, r.PublicURL)
	}
	if cfg.Accounts.RemovedPublicURL != "https://old.example.org" {
		t.Fatalf("old key not kept for the startup warning: %q", cfg.Accounts.RemovedPublicURL)
	}
}
