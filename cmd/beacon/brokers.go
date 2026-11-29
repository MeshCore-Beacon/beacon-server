// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"fmt"
	"strings"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
)

// brokerNames returns the names the two broker connections are shown and stored under: MQTT_BROKER_1_NAME and
// MQTT_BROKER_2_NAME when set, else mqtt1 and mqtt2. A name is 1 to 64 characters of a-z, 0-9, underscore or hyphen,
// like a rebroadcaster's source names, and the two must differ.
func brokerNames(name1, name2 string) (string, string, error) {
	names := [2]string{"mqtt1", "mqtt2"}
	for i, given := range [2]string{name1, name2} {
		given = strings.TrimSpace(given)
		if given == "" {
			continue
		}
		if !ingest.ValidBrokerName(given) {
			return "", "", fmt.Errorf("MQTT_BROKER_%d_NAME must be 1 to 64 characters of a-z, 0-9, underscore or hyphen", i+1)
		}
		names[i] = given
	}
	if names[0] == names[1] {
		return "", "", fmt.Errorf("MQTT_BROKER_1_NAME and MQTT_BROKER_2_NAME must differ (both are %q)", names[0])
	}
	return names[0], names[1], nil
}
