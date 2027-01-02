// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

// A name that matches several is answered the same way whether or not the client can show forms, and no form
// is ever sent.
func TestSeveralMatchesAreCandidatesInEveryClient(t *testing.T) {
	f := newFakeReads()
	var many []api.EntityMatch
	for i := range 6 {
		many = append(many, match("node", fmt.Sprintf("00000000-0000-4000-8000-00000000000%d", i), fmt.Sprintf("SE-%d", i), "partial_name", "GOT"))
	}
	f.entities(many...)
	f.json("/nodes/"+many[3].ID.String(), `{"id":"`+many[3].ID.String()+`","name":"SE-3"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	forms := 0
	c := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, &sdk.ClientOptions{
		ElicitationHandler: func(context.Context, *sdk.ElicitRequest) (*sdk.ElicitResult, error) {
			forms++
			return &sdk.ElicitResult{Action: "decline"}, nil
		},
	})
	withForms, err := c.Connect(context.Background(), &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer withForms.Close()
	var answers []string
	for _, cs := range []*sdk.ClientSession{connect(t, srv.URL, ""), withForms} {
		env, res := call(t, cs, "beacon_get_node", map[string]any{"node": "SE-"})
		if env.Status != "ambiguous" || env.Argument != "node" || env.Query != "SE-" || len(env.Candidates) != 5 || env.HasMore == nil || !*env.HasMore || res.IsError {
			t.Fatalf("%+v", env)
		}
		first := env.Candidates[0]
		if first["type"] != "repeater" || first["kind"] != "node" || first["lastSeen"] != "2026-01-01T00:00:00Z" {
			t.Errorf("candidate %v", first)
		}
		if strings.Contains(strings.ToLower(env.Summary), "ask") {
			t.Errorf("the summary tells the model to ask: %s", env.Summary)
		}
		answers = append(answers, res.Content[0].(*sdk.TextContent).Text)
		// The exact ID then works straight away.
		if env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": env.Candidates[3]["id"]}); env.Status != "ok" {
			t.Errorf("by candidate id: %q", env.Status)
		}
	}
	if forms != 0 || answers[0] != answers[1] {
		t.Errorf("%d forms; same answer: %v", forms, answers[0] == answers[1])
	}
}

func TestExactNamesDecide(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`","name":"Ridge"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	ask := func() envelope {
		env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": " ridge "})
		return env
	}
	f.entities(match("node", nodeA, "Ridge", "exact_name"), match("node", nodeB, "Ridge South", "partial_name"))
	if env := ask(); env.Status != "ok" || env.Scope["nodeId"] != nodeA {
		t.Errorf("one exact name: %+v", env)
	}
	f.entities(match("node", nodeA, "Ridge", "exact_name"), match("node", nodeB, " RIDGE", "exact_name"), match("node", nodeC, "Ridge South", "partial_name"))
	if env := ask(); env.Status != "ambiguous" || len(env.Candidates) != 3 || *env.HasMore {
		t.Errorf("two identical names: %+v", env)
	}
	f.entities(match("node", nodeA, "Ridge North", "partial_name"))
	if env := ask(); env.Status != "ok" {
		t.Errorf("one partial name: %+v", env)
	}
	if env, _ := call(t, cs, "beacon_get_node_history", map[string]any{"kind": "activity", "node": "ridge"}); env.Status == "ambiguous" {
		t.Errorf("one partial name: %+v", env)
	}
	f.entities()
	if env := ask(); env.Status != "not_found" || env.Kind != "node" || env.Reason != "" {
		t.Errorf("no match: %+v", env)
	}
}

// A UUID goes straight to the data. A name costs one lookup inside the same call, never a call of its own.
func TestIdentifiersCostAsFewReadsAsTheyCan(t *testing.T) {
	f := newFakeReads()
	f.entities(match("node", nodeA, "Ridge", "exact_name", "GOT"), match("node", nodeB, "Ridge South", "partial_name", "GOT"))
	f.json("/nodes/"+nodeA+"/activity", activityJSON)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for ref, want := range map[string][]string{nodeA: {"/nodes/" + nodeA + "/activity"}, "Ridge": {"/entities", "/nodes/" + nodeA + "/activity"}} {
		before := f.count()
		if env, _ := call(t, cs, "beacon_get_node_history", map[string]any{"node": ref, "kind": "activity"}); env.Status != "ok" {
			t.Errorf("%s: %+v", ref, env)
		}
		var paths []string
		for _, r := range f.requests[before:] {
			paths = append(paths, strings.TrimPrefix(r.URL.Path, "/api/v1"))
		}
		if !reflect.DeepEqual(paths, want) {
			t.Errorf("%s was read as %v", ref, paths)
		}
	}
}

// Choosing a candidate keeps the area of the first call, and an ID does not get around the area.
func TestACandidateIsRetriedInTheSameArea(t *testing.T) {
	f := newFakeReads()
	f.entities(match("node", nodeA, "SE-1", "partial_name", "GOT"), match("node", nodeB, "SE-2", "partial_name", "GOT"), match("node", nodeC, "SE-3", "partial_name", "STO"))
	byID := f.routes["/entities"]
	f.routes["/entities"] = func(r *http.Request) (int, string) {
		if id := r.URL.Query().Get("query"); uuidSpec.MatchString(id) {
			one := newFakeReads()
			area := map[string]string{nodeA: "GOT", nodeB: "GOT", nodeC: "STO"}[id]
			one.entities(match("node", id, "SE", "id", area))
			return one.routes["/entities"](r)
		}
		return byID(r)
	}
	f.json("/nodes/"+nodeB+"/activity", activityJSON)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	ask := func(ref any) envelope {
		env, _ := call(t, cs, "beacon_get_node_history", map[string]any{"node": ref, "kind": "activity", "iata": "GOT"})
		return env
	}
	env := ask("SE-")
	if env.Status != "ambiguous" || len(env.Candidates) != 2 {
		t.Fatalf("%+v", env)
	}
	if env := ask(env.Candidates[1]["id"]); env.Status != "ok" || env.Scope["nodeId"] != nodeB {
		t.Errorf("by candidate: %+v", env)
	}
	if env := ask(nodeC); env.Status != "not_found" || env.Reason != "outside_requested_area" {
		t.Errorf("an ID from elsewhere: %+v", env)
	}
}

func TestEntityAnswersShareOneShape(t *testing.T) {
	f := newFakeReads()
	f.entities(match("observer", nodeB, "Hill", "id", "GOT"), match("node", nodeA, "Hill", "exact_name", "GOT", "STO"))
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_find_entity", map[string]any{"query": "hill"})
	rows, _ := env.Data.([]any)
	if env.Status != "ok" || len(rows) != 2 || *env.HasMore {
		t.Fatalf("%+v", env)
	}
	for _, r := range rows {
		for _, k := range []string{"id", "name", "kind", "areas", "matchType"} {
			if r.(map[string]any)[k] == nil {
				t.Errorf("%v lacks %s", r, k)
			}
		}
	}
	// An observer resolves by public key too: the lookup gets the key as it is.
	f.json("/observers/"+nodeB, `{"id":"`+nodeB+`"}`)
	key := strings.Repeat("ab", 32)
	if env, _ := call(t, cs, "beacon_get_observer", map[string]any{"observer": key}); env.Status != "ok" || env.Scope["observerId"] != nodeB {
		t.Errorf("by key: %+v", env)
	}
}

func TestEntityOutsideTheRequestedArea(t *testing.T) {
	f := newFakeReads()
	f.entities(match("observer", nodeA, "Hill", "exact_name", "GOT"))
	f.json("/observers/"+nodeA, `{"id":"`+nodeA+`"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, ref := range []string{"Hill", nodeA, strings.Repeat("ab", 32)} {
		env, res := call(t, cs, "beacon_get_observer", map[string]any{"observer": ref, "iata": "STO"})
		if env.Status != "not_found" || env.Reason != "outside_requested_area" || env.Kind != "observer" || res.IsError ||
			!reflect.DeepEqual(env.Scope["iata"], []any{"STO"}) {
			t.Errorf("%s: %+v", ref, env)
		}
		env, _ = call(t, cs, "beacon_get_observer", map[string]any{"observer": ref, "iata": "GOT"})
		if env.Status != "ok" || env.Scope["areaLimits"] == nil {
			t.Errorf("%s inside: %+v", ref, env)
		}
	}
}
