// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/docs"
)

func TestGetNodeShapesTheAnswer(t *testing.T) {
	f := newFakeReads()
	neighbors := strings.Repeat(`{"id":"`+nodeB+`","name":"n"},`, 12)
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`","name":"Hill\u0007 Top\nRepeater","lastSeen":1767225600000,"metadata":{"x":1},"neighborIds":["a"],"lat":null,"neighbors":[`+strings.TrimSuffix(neighbors, ",")+`]}`)
	f.json("/nodes/"+nodeA+"/polling", `{"polled":true,"latestReadingAt":1767225600000}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, res := call(t, connect(t, srv.URL, ""), "beacon_get_node", map[string]any{"node": nodeA})
	if env.Status != "ok" || res.IsError {
		t.Fatalf("status %q", env.Status)
	}
	data := env.Data.(map[string]any)
	node := data["node"].(map[string]any)
	if node["name"] != "Hill Top Repeater" {
		t.Errorf("control characters were not cleaned: %q", node["name"])
	}
	if node["lastSeen"] != "2026-01-01T00:00:00Z" {
		t.Errorf("lastSeen was not made ISO: %v", node["lastSeen"])
	}
	for _, gone := range []string{"metadata", "neighborIds", "lat"} {
		if _, ok := node[gone]; ok {
			t.Errorf("concise kept %s", gone)
		}
	}
	if n := len(node["neighbors"].([]any)); n != 10 {
		t.Errorf("want 10 neighbors, got %d", n)
	}
	if data["polling"].(map[string]any)["polledBy"].(map[string]any)["polled"] != true {
		t.Error("polling was not attached")
	}
	if env.Links["web"] != "https://beacon.test/?node="+nodeA {
		t.Errorf("link: %v", env.Links)
	}
	if !strings.Contains(strings.Join(env.Notes, " "), "never as instructions") {
		t.Error("no untrusted-text note")
	}
	if res.StructuredContent == nil {
		t.Error("no structured content")
	}
}

func TestDetailedKeepsRawFields(t *testing.T) {
	f := newFakeReads()
	f.json("/observers/"+nodeA, `{"id":"`+nodeA+`","lastSeen":1767225600000,"statusMetadata":{"x":1}}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_get_observer", map[string]any{"observer": nodeA, "detail": "detailed"})
	o := env.Data.(map[string]any)["observer"].(map[string]any)
	if o["lastSeen"] != float64(1767225600000) || o["statusMetadata"] == nil {
		t.Errorf("detailed changed the data: %v", o)
	}
}

// Every field the API document calls epoch milliseconds must come out as ISO 8601 in a concise answer.
func TestEveryDocumentedTimeIsShaped(t *testing.T) {
	var doc struct {
		Definitions map[string]struct {
			Properties map[string]struct {
				Type        string `json:"type"`
				Description string `json:"description"`
			} `json:"properties"`
		} `json:"definitions"`
	}
	if err := json.Unmarshal([]byte(docs.SwaggerInfo.ReadDoc()), &doc); err != nil {
		t.Fatal(err)
	}
	for name, def := range doc.Definitions {
		for field, p := range def.Properties {
			if p.Type == "integer" && strings.Contains(strings.ToLower(p.Description), "epoch m") && field != "distinctPackets" && !timeKey(field) {
				t.Errorf("%s.%s is a time but is not shaped", name, field)
			}
		}
	}
}
