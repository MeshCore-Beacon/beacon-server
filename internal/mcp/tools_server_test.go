// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"strings"
	"testing"
)

func TestServerInfoSections(t *testing.T) {
	f := newFakeReads()
	f.json("/info", `{"serverVersion":"9.9.9"}`)
	f.json("/scopes/#bc", `{"name":"#bc"}`)
	f.json("/scopes", `["#bc","#on"]`)
	f.json("/brokers", `[{"name":"mqtt1","connected":true}]`)
	f.json("/brokers/sources", `[{"name":"east"}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	get := func(args map[string]any) envelope {
		env, _ := call(t, cs, "beacon_get_server_info", args)
		return env
	}
	if env := get(nil); env.Scope["section"] != "info" || env.Data.(map[string]any)["server"] == nil {
		t.Errorf("info: %+v", env)
	}
	if env := get(map[string]any{"section": "scopes", "scope": "#bc"}); env.Status != "ok" || env.Data.(map[string]any)["name"] != "#bc" {
		t.Errorf("scope detail: %q %v", env.Status, env.Data)
	}
	if env := get(map[string]any{"section": "scopes", "iata": "YOW"}); len(env.Data.([]any)) != 2 {
		t.Errorf("scope list: %v", env.Data)
	}
	if env := get(map[string]any{"section": "scopes", "scope": "../admin"}); env.Status != "error" {
		t.Error("a scope name with a slash was accepted")
	}
	if env := get(map[string]any{"section": "brokers"}); env.Data.([]any)[0].(map[string]any)["name"] != "mqtt1" {
		t.Errorf("brokers: %v", env.Data)
	}
	if env := get(map[string]any{"section": "broker_sources"}); env.Data.([]any)[0].(map[string]any)["name"] != "east" {
		t.Errorf("sources: %v", env.Data)
	}
}

func TestAreaListSaysWhenItIsCut(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", "["+strings.TrimSuffix(strings.Repeat(`{"iata":"AAA"},`, maxAreas+5), ",")+"]")
	f.json("/regions", `[{"slug":"east"}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, res := call(t, connect(t, srv.URL, ""), "beacon_list_areas", nil)
	if res.IsError || len(env.Data.(map[string]any)["iatas"].([]any)) != maxAreas || len(env.Notes) != 1 || !strings.Contains(env.Notes[0], "1005 iatas") {
		t.Errorf("status %q notes %v", env.Status, env.Notes)
	}
}

// Search knows only what is set up in Beacon: the codes, their display names and the regions.
func TestAreasAreFoundByConfiguredName(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"GOT","displayName":"Göteborg Landvetter"},{"iata":"STO","displayName":null},{"iata":"YOW","displayName":"Ottawa"}]`)
	f.json("/regions", `[{"slug":"east","name":"Eastern Ontario"}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for search, want := range map[string][2]string{"Göteborg": {"GOT", "name"}, " goteborg ": {"GOT", "name"}, "ottawa": {"YOW", "name"}, "sto": {"STO", "code"}} {
		env, _ := call(t, cs, "beacon_list_areas", map[string]any{"search": search})
		data, _ := env.Data.(map[string]any)
		rows, _ := data["iatas"].([]any)
		if len(rows) != 1 || rows[0].(map[string]any)["iata"] != want[0] || rows[0].(map[string]any)["matchType"] != want[1] {
			t.Errorf("%s: %v", search, env.Data)
		}
	}
	for _, search := range []string{"gothenburg", "stockholm"} {
		if env, _ := call(t, cs, "beacon_list_areas", map[string]any{"search": search}); env.Status != "not_found" {
			t.Errorf("%s is not configured but gave %q: %v", search, env.Status, env.Data)
		}
	}
	env, _ := call(t, cs, "beacon_list_areas", map[string]any{"search": "ONT"})
	if data, _ := env.Data.(map[string]any); data == nil || len(data["iatas"].([]any)) != 0 || len(data["regions"].([]any)) != 1 {
		t.Errorf("region by name: %v", env.Data)
	}
}

func TestServerInfoListsUseTheDefaultLimit(t *testing.T) {
	f := newFakeReads()
	f.json("/scopes", `[`+strings.TrimSuffix(strings.Repeat(`{"name":"#bc"},`, 30), ",")+`]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_get_server_info", map[string]any{"section": "scopes"})
	if len(env.Data.([]any)) != defaultLimit || *env.Page.Total != 30 {
		t.Errorf("%d rows, page %+v", len(env.Data.([]any)), env.Page)
	}
}
