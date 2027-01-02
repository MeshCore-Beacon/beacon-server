// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

const (
	id36  = `([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})`
	jsonT = "application/json"
)

// resourceRoute maps one URI shape to a public read. The patterns are anchored and take only the
// characters an identifier can hold, so a URI cannot reach any other path.
type resourceRoute struct {
	template string
	name     string
	title    string
	desc     string
	pattern  *regexp.Regexp
	read     resourceRead
	finish   func(raw json.RawMessage, answer map[string]any) error // adds what the read leaves to be worked out; may be nil
}

// resourceRead turns what the pattern matched into a read. It may look things up first.
type resourceRead func(ctx context.Context, s *service, m []string) (path string, params url.Values, err error)

func route(template, name, title, desc, pattern string, read resourceRead) resourceRoute {
	return resourceRoute{template: template, name: name, title: title, desc: desc, pattern: regexp.MustCompile("^" + pattern + "$"), read: read}
}

func plain(prefix, suffix string) resourceRead { return with(prefix, suffix, nil) }

func with(prefix, suffix string, params url.Values) resourceRead {
	return func(_ context.Context, _ *service, m []string) (string, url.Values, error) {
		return prefix + strings.ToLower(m[1]) + suffix, params, nil
	}
}

var resourceRoutes = []resourceRoute{
	route("beacon://nodes/{id}", "node", "Node", "One node's details. Supports live update notices.",
		`beacon://nodes/`+id36, plain("/nodes/", "")),
	route("beacon://nodes/{id}/polling", "node-polling", "Node polling", "Who polls a node for telemetry.",
		`beacon://nodes/`+id36+`/polling`, plain("/nodes/", "/polling")),
	route("beacon://nodes/{id}/telemetry", "node-telemetry", "Node telemetry", "A polled node's readings over the last 7 days.",
		`beacon://nodes/`+id36+`/telemetry`, plain("/nodes/", "/telemetry")),
	route("beacon://nodes/{id}/neighbors", "node-neighbors", "Node neighbors", "Nodes heard next to this one.",
		`beacon://nodes/`+id36+`/neighbors`, plain("/nodes/", "/neighbors")),
	route("beacon://nodes/{id}/activity", "node-activity", "Node activity", "Hourly heard-activity for the last 24 hours.",
		`beacon://nodes/`+id36+`/activity`, with("/nodes/", "/activity", activityParams(""))).finishing(activityValidity),
	route("beacon://observers/{id}", "observer", "Observer", "One observer's details. Supports live update notices.",
		`beacon://observers/`+id36, plain("/observers/", "")),
	route("beacon://packets/{hash}", "packet", "Packet", "One packet with its observations.",
		`beacon://packets/([0-9a-fA-F]{8,64})`, plain("/packets/", "")),
	route("beacon://channels/{id}", "channel", "Channel", "One public channel.",
		`beacon://channels/([0-9]{1,9})`, plain("/channels/", "")),
	route("beacon://traces/{tag}", "trace", "Trace", "One trace run.",
		`beacon://traces/([0-9a-fA-F]{1,32})`, plain("/traces/", "")),
	route("beacon://regions/{id}", "region", "Region", "One region and its IATA codes.",
		`beacon://regions/([0-9]{1,9})`, plain("/regions/", "")),
	route("beacon://iatas/{iata}", "iata", "IATA area", "One IATA area.",
		`beacon://iatas/([A-Za-z0-9]{2,8})`, func(_ context.Context, _ *service, m []string) (string, url.Values, error) {
			return "/iatas/" + strings.ToUpper(m[1]), nil, nil
		}),
	route("beacon://iatas/{iata}/overview", "iata-overview", "IATA area overview", "Activity in one IATA area over a fixed window of 24 hours. coverage and missingHours say how much of it the totals hold.",
		`beacon://iatas/([A-Za-z0-9]{2,8})/overview`, func(ctx context.Context, s *service, m []string) (string, url.Values, error) {
			q, err := s.inArea(ctx, areaInput{IATA: &m[1]}) // the read itself answers zeros for a code nobody knows
			if err != nil {
				return "", nil, err
			}
			return "/stats/overview", q.params, nil
		}).finishing(overviewValidity),
}

func (r resourceRoute) finishing(finish func(json.RawMessage, map[string]any) error) resourceRoute {
	r.finish = finish
	return r
}

// overviewValidity says how much of its window an overview counted. Totals over no hours at all become null: the
// zeros there are not counts.
func overviewValidity(raw json.RawMessage, answer map[string]any) error {
	var o api.StatsOverview
	if err := decode(raw, &o); err != nil {
		return err
	}
	h := overviewHours(o)
	answer["coverage"] = h.coverage()
	if h.coverage() == coverageNone {
		answer["reason"] = noCompleteHours
		for total := range overviewTotals(o) {
			answer[total] = nil
		}
	}
	return nil
}

// activityValidity says how much of its window a node's activity is known for, as the tools do.
func activityValidity(raw json.RawMessage, answer map[string]any) error {
	var act api.NodeActivity
	if err := decode(raw, &act); err != nil {
		return err
	}
	answer["coverage"] = activityCoverage(&act)
	unknownActivity(&act).describe(answer)
	if summary, ok := answer["summary"].(map[string]any); ok && act.Summary.Observations == 0 && activityCoverage(&act) == coverageNone {
		summary["observations"] = nil
	}
	return nil
}

func (s *service) addResources() {
	for _, r := range resourceRoutes {
		s.server.AddResourceTemplate(&sdk.ResourceTemplate{
			URITemplate: r.template, Name: r.name, Title: r.title, Description: r.desc, MIMEType: jsonT,
		}, func(ctx context.Context, req *sdk.ReadResourceRequest) (*sdk.ReadResourceResult, error) {
			// A template matches any text in its variables; the pattern takes only what an identifier can hold.
			m := r.pattern.FindStringSubmatch(req.Params.URI)
			if m == nil {
				return nil, sdk.ResourceNotFoundError(cleanString(req.Params.URI, 200))
			}
			path, q, err := r.read(ctx, s, m)
			var unknown *verdict
			if errors.As(err, &unknown) {
				return nil, sdk.ResourceNotFoundError(req.Params.URI)
			} else if err != nil {
				return nil, err
			}
			return s.jsonResource(ctx, req.Params.URI, path, q, r.finish)
		})
	}
	s.server.AddResource(&sdk.Resource{
		URI: "beacon://server/info", Name: "server-info", Title: "Server info", MIMEType: jsonT,
		Description: "Server version, features and display units.",
	}, func(ctx context.Context, req *sdk.ReadResourceRequest) (*sdk.ReadResourceResult, error) {
		return s.jsonResource(ctx, req.Params.URI, "/info", nil, nil)
	})
	s.server.AddResource(&sdk.Resource{
		URI: overviewURI, Name: "overview", Title: "How to use this server", MIMEType: "text/markdown",
		Description: "MeshCore concepts and the tools this server offers.",
	}, func(context.Context, *sdk.ReadResourceRequest) (*sdk.ReadResourceResult, error) {
		return contents(s.guide()), nil
	})
}

const overviewURI = "beacon://docs/overview"

// contents wraps a text. The SDK fills in the URI and the media type.
func contents(text string) *sdk.ReadResourceResult {
	return &sdk.ReadResourceResult{Contents: []*sdk.ResourceContents{{Text: text}}}
}

func (s *service) jsonResource(ctx context.Context, uri, path string, q url.Values, finish func(json.RawMessage, map[string]any) error) (*sdk.ReadResourceResult, error) {
	raw, err := s.get(ctx, path, q)
	if err != nil {
		if ce, ok := err.(*callError); ok && ce.Code == codeNotFound {
			return nil, sdk.ResourceNotFoundError(uri)
		}
		return nil, err
	}
	sh, err := shape(raw, false)
	if err != nil {
		return nil, err
	}
	if finish != nil {
		if err := finish(raw, sh.object()); err != nil {
			return nil, err
		}
	}
	body, err := json.Marshal(sh.value)
	if err != nil || len(body) > resultMaxBytes {
		return nil, &callError{Code: codeTooLarge, Message: "This resource is too large to read. Use the matching tool with a limit."}
	}
	return contents(string(body)), nil
}

// guide is the server instructions and tool list as a readable document.
func (s *service) guide() string {
	var b strings.Builder
	b.WriteString("# MeshCore Beacon\n\n")
	b.WriteString(instructions)
	b.WriteString("\n\n## Tools\n\n")
	for _, t := range s.tools {
		b.WriteString("- `" + t.Name + "`: " + t.Description + "\n")
	}
	return b.String()
}
