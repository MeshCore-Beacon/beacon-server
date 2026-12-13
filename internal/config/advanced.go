// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package config

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

type AdvancedRule struct {
	ID      string `yaml:"id"`
	Channel int64  `yaml:"channel_id"`
	Prefix  string `yaml:"prefix"`
}

type Advanced struct {
	Enabled     bool           `yaml:"enabled"`
	Retention   time.Duration  `yaml:"retention"`
	Staging     time.Duration  `yaml:"staging"`
	Budget      time.Duration  `yaml:"budget"`
	Jobs        int            `yaml:"jobs_per_pass"`
	Packets     bool           `yaml:"packets"`
	Paths       bool           `yaml:"paths"`
	Requests    bool           `yaml:"requests"`
	Comparisons bool           `yaml:"comparisons"`
	EstimateMS  int            `yaml:"missing_request_ms"`
	Rules       []AdvancedRule `yaml:"rules"`
	Export      bool           `yaml:"export"`
	Labels      bool           `yaml:"public_labels"`
}

func (a *Advanced) Validate() error {
	if a.Retention == 0 {
		a.Retention = 30 * 24 * time.Hour
	}
	if a.Staging == 0 {
		a.Staging = 96 * time.Hour
	}
	if a.Budget == 0 {
		a.Budget = 5 * time.Minute
	}
	if a.Jobs == 0 {
		a.Jobs = 6
	}
	if a.Retention < time.Hour || a.Retention > 366*24*time.Hour || a.Staging < time.Hour || a.Staging > 31*24*time.Hour || a.Budget < time.Second || a.Budget > time.Hour || a.Jobs < 1 || a.Jobs > 120 {
		return fmt.Errorf("invalid advanced statistics resource limits")
	}
	if a.Enabled && (a.Paths || a.Requests || a.Comparisons) && !a.Packets {
		return fmt.Errorf("advanced paths, requests and comparisons require packets")
	}
	if a.Enabled && a.Packets && (a.Staging < 80*time.Hour || a.Retention < 80*time.Hour) {
		return fmt.Errorf("advanced packet windows require at least 80h staging and retention")
	}
	if a.EstimateMS < 0 || a.EstimateMS > 60000 || len(a.Rules) > 16 {
		return fmt.Errorf("invalid advanced comparison settings")
	}
	seen := map[string]bool{}
	for _, r := range a.Rules {
		if !regexp.MustCompile(`^[a-zA-Z0-9_-]{1,40}$`).MatchString(r.ID) || seen[r.ID] || r.Channel <= 0 || strings.TrimSpace(r.Prefix) == "" || len(r.Prefix) > 64 || strings.ContainsRune(r.Prefix, 0) {
			return fmt.Errorf("invalid advanced classifier")
		}
		seen[r.ID] = true
	}
	return nil
}
