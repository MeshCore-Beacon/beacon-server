// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"context"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

func (s *service) addServerTools() {
	addTool(s, "beacon_get_server_info", "Server info",
		"What this Beacon server is and how it is set up. section info (default) gives version, features, display units and the limits of these tools. brokers lists the MQTT brokers it ingests from and whether each is connected; broker_sources the original broker names observers were seen on in the last 30 days. Brokers are how reports arrive, not radio hops. scopes lists the transport scopes known in an area, or one by name: a scope such as #bc limits how far a flood packet travels.",
		s.getServerInfo)
	addTool(s, "beacon_list_areas", "List areas",
		"The areas this server covers: IATA codes with display name, and regions (named groups of IATA codes). Use it when a question names a place and you do not know its code: search matches the codes and the names set up on this server. Servers can have hundreds of codes, so filter with search when you can.",
		s.listAreas)
}

type serverInfoInput struct {
	Section string `json:"section,omitempty" enum:"info,brokers,broker_sources,scopes" jsonschema:"What to show. Default info."`
	areaInput
	Scope string `json:"scope,omitempty" blank:"no" jsonschema:"With section scopes: one scope to get the details of, e.g. #bc. Case-sensitive."`
	limitInput
	detailInput
}

func (in serverInfoInput) smaller() string {
	if in.Section == "" || in.Section == "info" || in.Scope != "" {
		return "" // neither takes a limit
	}
	return in.limitInput.smaller()
}

func (s *service) getServerInfo(ctx context.Context, in serverInfoInput) (*envelope, error) {
	section := cmp.Or(in.Section, "info")
	use := "section " + section
	if section != "scopes" {
		if err := refuse(use, option{"scope", in.Scope != ""}, option{"an area", in.given()}); err != nil {
			return nil, err
		}
	}
	q, limit := newQuery(), in.limit()
	q.scope["section"] = section
	switch section {
	case "brokers":
		return s.list(ctx, "/brokers", q, limit, in.detailed(), "broker(s)")
	case "broker_sources":
		return s.list(ctx, "/brokers/sources", q, limit, in.detailed(), "broker(s)")
	case "scopes":
		return s.scopes(ctx, in, limit)
	}
	if err := refuse(use, option{"limit", in.Limit != 0}); err != nil {
		return nil, err
	}
	info, err := s.fetch(ctx, "/info", nil, in.detailed())
	if err != nil {
		return nil, err
	}
	return &envelope{Scope: q.scope, Summary: "Beacon server " + s.version + ", read-only access.", Data: map[string]any{
		"server": info.value,
		"mcp": map[string]any{
			"access":           "read-only public data; no accounts, no writes",
			"defaultLimit":     defaultLimit,
			"maxLimit":         maxLimit,
			"lookupsPerCall":   callMaxReads,
			"callTimeoutSecs":  int(callDeadline / time.Second),
			"liveSubscription": s.subscriptionsOn(),
		},
	}}, nil
}

func (s *service) scopes(ctx context.Context, in serverInfoInput, limit int) (*envelope, error) {
	if in.Scope != "" {
		if err := refuse("one scope", option{"an area", in.given()}, option{"limit", in.Limit != 0}); err != nil {
			return nil, err
		}
		if strings.ContainsAny(in.Scope, "/?") || len(in.Scope) > 64 {
			return nil, errInvalid("%q is not a scope name.", in.Scope)
		}
		q := newQuery()
		q.scope["scope"] = in.Scope
		return s.one(ctx, "/scopes/"+url.PathEscape(in.Scope), q, in.detailed(), "Scope detail.")
	}
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	return s.list(ctx, "/scopes", q, limit, in.detailed(), "scope(s)")
}

type listAreasInput struct {
	Search string `json:"search,omitempty" jsonschema:"Only areas whose code or configured name contains this text, e.g. Ottawa. matchType says which."`
	detailInput
}

// maxAreas bounds the area list. A server that imports a full airport catalogue has several hundred.
const maxAreas = 1000

func (listAreasInput) smaller() string { return "search to filter" }

func (s *service) listAreas(ctx context.Context, in listAreasInput) (*envelope, error) {
	search := fold(in.Search)
	env := &envelope{Scope: map[string]any{}}
	if search != "" {
		env.Scope["search"] = search
	}
	data, total := map[string]any{}, map[string]int{}
	for _, kind := range []string{"iatas", "regions"} {
		sh, err := s.fetch(ctx, "/"+kind, nil, in.detailed())
		if err != nil {
			return nil, err
		}
		rows, _ := sh.value.([]any)
		kept := []any{}
		for _, r := range rows {
			if row, ok := r.(map[string]any); ok && matchArea(row, search) {
				kept = append(kept, row)
			}
		}
		if len(kept) > maxAreas {
			env.Notes = append(env.Notes, "Only the first "+strconv.Itoa(maxAreas)+" of "+strconv.Itoa(len(kept))+" "+kind+" are listed. Filter with search.")
			kept = kept[:maxAreas]
		}
		data[kind], total[kind] = kept, len(kept)
	}
	if total["iatas"]+total["regions"] == 0 {
		env.Status, env.Summary = "not_found", "No area on this server matches. search only knows the codes and names set up here. Without it this lists them all."
		return env, nil
	}
	env.Data = data
	env.Summary = strconv.Itoa(total["iatas"]) + " IATA area(s) and " + strconv.Itoa(total["regions"]) + " region(s)."
	return env, nil
}

// matchArea reports whether a row's code or configured name contains search, and adds which one did.
func matchArea(row map[string]any, search string) bool {
	has := func(field string) bool {
		v, _ := row[field].(string)
		return strings.Contains(fold(v), search)
	}
	switch {
	case search == "":
	case has("iata") || has("slug"):
		row["matchType"] = "code"
	case has("displayName") || has("name"):
		row["matchType"] = "name"
	default:
		return false
	}
	return true
}

// fold lowercases text, drops accents and collapses spaces, so "Göteborg" and "goteborg" compare equal.
func fold(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Mn, r) {
			return -1
		}
		return r
	}, norm.NFD.String(strings.ToLower(text)))
	return strings.Join(strings.Fields(text), " ")
}
