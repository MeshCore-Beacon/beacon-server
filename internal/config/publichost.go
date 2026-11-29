// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package config

import (
	"net"
	"os"
	"strings"
)

// PublicHosts are the hosts this instance is reached at, from the deployment environment: the same DOMAIN and
// WEB_DOMAIN the proxy in front of the server is given.
type PublicHosts struct {
	// API is where the API answers, which is the host observers have in poll.url. Empty when DOMAIN is unset.
	API string
	// Web is where users open the web app: WEB_DOMAIN, or API when the two share a host.
	Web string
}

// EnvPublicHosts reads DOMAIN and WEB_DOMAIN.
func EnvPublicHosts() PublicHosts {
	h := PublicHosts{API: cleanPublicHost(os.Getenv("DOMAIN")), Web: cleanPublicHost(os.Getenv("WEB_DOMAIN"))}
	if h.Web == "" {
		h.Web = h.API
	}
	return h
}

// cleanPublicHost lowercases a host[:port] and drops a scheme or trailing slash someone left on it.
func cleanPublicHost(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	if i := strings.Index(s, "://"); i >= 0 {
		s = s[i+3:]
	}
	return strings.TrimRight(s, "/")
}

// HostOnly drops the port from a host[:port], keeping an IPv6 literal whole without its brackets.
func HostOnly(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return strings.TrimSuffix(strings.TrimPrefix(hostport, "["), "]")
}

// WebURL is the web app's address: https, or http for a local host. Empty when no host is set.
func (h PublicHosts) WebURL() string {
	if h.Web == "" {
		return ""
	}
	if name := HostOnly(h.Web); name == "localhost" || name == "127.0.0.1" {
		return "http://" + h.Web
	}
	return "https://" + h.Web
}
