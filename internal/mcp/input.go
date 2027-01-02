// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"encoding/json"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
)

const (
	defaultLimit = 20
	maxLimit     = 50
)

// The arguments many tools share. A tool's input is a struct that embeds those it takes; inputSchema turns the
// struct into the schema the SDK validates calls against. A zero value means "left out"; where zero or blank is
// something a caller can say, the field is a pointer.
type (
	// areaInput has no regionId: the slug does the same job, and every argument costs each client tokens.
	// Its pointers tell a blank area, which is an error, from one left out, which means everywhere.
	areaInput struct {
		IATA   *string `json:"iata,omitempty" jsonschema:"Area: IATA codes, e.g. YOW,YUL."`
		Region *string `json:"region,omitempty" jsonschema:"Region slug, instead of iata."`
	}
	detailInput struct {
		Detail string `json:"detail,omitempty" enum:"concise,detailed" jsonschema:"Default concise. detailed: all fields, raw epoch-ms times."`
	}
	limitInput struct {
		Limit int `json:"limit,omitempty" min:"1" max:"50" jsonschema:"Rows. Default 20."`
	}
	cursorInput struct {
		Cursor string `json:"cursor,omitempty" jsonschema:"page.nextCursor of the previous call."`
	}
	sinceInput struct {
		Since string `json:"since,omitempty" jsonschema:"Window start: an age (24h, 7d), a date or ISO 8601 time."`
	}
	untilInput struct {
		Until string `json:"until,omitempty" jsonschema:"Window end, likewise. Default now."`
	}
	nodeInput struct {
		areaInput
		Node string `json:"node" jsonschema:"UUID, name, or public key (or 6+ hex of it)."`
	}
	observerInput struct {
		areaInput
		Observer string `json:"observer" jsonschema:"UUID, display name or public key."`
	}
)

func (a areaInput) given() bool { return a.IATA != nil || a.Region != nil }

func (d detailInput) detailed() bool { return d.Detail == "detailed" }

// bulky reports whether a concise answer would be smaller.
func (d detailInput) bulky() bool { return d.detailed() }

func (l limitInput) limit() int { return cmp.Or(l.Limit, defaultLimit) }

// smaller says how to ask for less. An input whose tool takes other arguments for that has its own.
func (l limitInput) smaller() string { return "a lower limit" }

// inputSchema derives a tool's input schema from its struct, and adds what the SDK reads no tags for: enum, min
// and max. A required string may not be empty, nor one tagged blank:"no": an optional name that changes what the
// tool reads, so that a blank one would otherwise answer about everything.
func inputSchema[In any]() *jsonschema.Schema {
	schema := schemaOf[In]()
	for _, f := range reflect.VisibleFields(reflect.TypeFor[In]()) {
		name, options, _ := strings.Cut(f.Tag.Get("json"), ",")
		p := schema.Properties[name]
		if f.Anonymous || p == nil {
			continue
		}
		if values := f.Tag.Get("enum"); values != "" {
			for v := range strings.SplitSeq(values, ",") {
				p.Enum = append(p.Enum, v)
			}
		} else if p.Type == "string" && (options == "" || f.Tag.Get("blank") == "no") {
			p.MinLength = new(1)
		}
		p.Minimum, p.Maximum = bound(f.Tag.Get("min")), bound(f.Tag.Get("max"))
	}
	return schema
}

func bound(tag string) *float64 {
	if tag == "" {
		return nil
	}
	n, err := strconv.ParseFloat(tag, 64)
	if err != nil {
		panic(err) // a typing mistake in a struct tag; any test that builds the server finds it
	}
	return &n
}

// schemaOf is the schema the SDK's library infers for T, without null: a null argument is dropped before it is
// validated, and an answer leaves out what it does not have.
func schemaOf[T any]() *jsonschema.Schema {
	schema, err := jsonschema.For[T](nil)
	if err != nil {
		panic(err) // the types are fixed, so any test that builds the server finds it
	}
	withoutNull(schema)
	return schema
}

func withoutNull(s *jsonschema.Schema) {
	if s == nil {
		return
	}
	s.Types = slices.DeleteFunc(s.Types, func(t string) bool { return t == "null" })
	if len(s.Types) == 1 {
		s.Type, s.Types = s.Types[0], nil
	}
	for _, p := range s.Properties {
		withoutNull(p)
	}
	withoutNull(s.Items)
}

// normalize evens out how clients send arguments before the SDK validates them: null for one left out, spaces
// around a value, NULs in it, and numbers or switches as text. Values stay the JSON they were sent as, so a number keeps every
// digit. A cursor goes on untouched.
func normalize(in map[string]json.RawMessage, schema *jsonschema.Schema) {
	for name, raw := range in {
		if string(raw) == "null" {
			delete(in, name)
			continue
		}
		text := string(raw)
		if raw[0] == '"' {
			if name == "cursor" || json.Unmarshal(raw, &text) != nil {
				continue
			}
			// No stored text can hold a NUL: PostgreSQL refuses it, and the read would fail.
			if trimmed := strings.TrimSpace(strings.ReplaceAll(text, "\x00", "")); trimmed != text {
				text = trimmed
				in[name], _ = json.Marshal(text)
			}
		}
		p := schema.Properties[name]
		if p == nil || p.Type != "integer" && p.Type != "boolean" {
			continue
		}
		var v any
		if json.Unmarshal([]byte(text), &v) != nil {
			continue
		}
		switch v.(type) {
		case float64:
			if p.Type == "integer" {
				in[name] = json.RawMessage(zeroFraction.ReplaceAllString(text, ""))
			}
		case bool:
			if p.Type == "boolean" {
				in[name] = json.RawMessage(text)
			}
		}
	}
}

// zeroFraction is what some clients write after a whole number: 7.0. A Go integer does not decode from that.
var zeroFraction = regexp.MustCompile(`\.0+$`)
