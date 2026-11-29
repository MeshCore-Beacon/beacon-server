// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"strings"
	"testing"
)

func TestBrokerNames(t *testing.T) {
	for _, tc := range []struct{ in1, in2, want1, want2 string }{
		{"", "", "mqtt1", "mqtt2"},
		{"meshcore-ca-1", "", "meshcore-ca-1", "mqtt2"},
		{"", "letsmesh_eu", "mqtt1", "letsmesh_eu"},
		{" east ", "west", "east", "west"},
		{"mqtt2", "mqtt1", "mqtt2", "mqtt1"},
	} {
		n1, n2, err := brokerNames(tc.in1, tc.in2)
		if err != nil || n1 != tc.want1 || n2 != tc.want2 {
			t.Errorf("(%q, %q): %q %q %v", tc.in1, tc.in2, n1, n2, err)
		}
	}
	for name, tc := range map[string]struct{ in1, in2, key string }{
		"upper case":         {"MeshCore", "", "MQTT_BROKER_1_NAME"},
		"space inside":       {"", "my broker", "MQTT_BROKER_2_NAME"},
		"dot":                {"mqtt1.example.net", "", "MQTT_BROKER_1_NAME"},
		"too long":           {strings.Repeat("a", 65), "", "MQTT_BROKER_1_NAME"},
		"same name":          {"east", "east", "must differ"},
		"same as default":    {"mqtt2", "", "must differ"},
		"comma, a separator": {"a,b", "", "MQTT_BROKER_1_NAME"},
	} {
		if _, _, err := brokerNames(tc.in1, tc.in2); err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
