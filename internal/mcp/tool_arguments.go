// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const (
	defaultLimit = 20
	maxLimit     = 50
	maxCursorLen = 1280
)

// Optional inputs preserve explicit zero and false rather than applying a
// default to those values.
func ptr[T any](v T) *T { return &v }

func valueOr[T any](v *T, fallback T) T {
	if v != nil {
		return *v
	}
	return fallback
}

func optionalBool(v *bool) (bool, bool) { return valueOr(v, false), v != nil }

func detailed(detail, fields string) bool { return detail == "detailed" || fields != "" }

type listOptions struct {
	Limit  *int
	Detail string
	Fields string
}

func (a listOptions) limit() int     { return valueOr(a.Limit, defaultLimit) }
func (a listOptions) detailed() bool { return detailed(a.Detail, a.Fields) }

// wireArgs is used only for canonical cursor and choice receipts and for
// applying their pinned values. Domain handlers never receive this map.
// Raw JSON preserves exact numbers and the existing sorted-key receipt format.
type wireArgs map[string]json.RawMessage

func canonicalInput(input any) (wireArgs, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	var out wireArgs
	err = json.Unmarshal(body, &out)
	return out, err
}

func (a wireArgs) str(name string) string {
	var value string
	_ = json.Unmarshal(a[name], &value)
	return value
}

func (a wireArgs) has(name string) bool { _, ok := a[name]; return ok }

func (a wireArgs) setString(name, value string) {
	a[name], _ = json.Marshal(value)
}

func (a wireArgs) boolean(name string) bool {
	var value bool
	_ = json.Unmarshal(a[name], &value)
	return value
}

// Decode without rounding JSON integers through float64 before validation.
func decodeArguments(raw []byte, out *map[string]any) error {
	if !json.Valid(raw) {
		return errors.New("invalid JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		return err
	}
	if *out == nil {
		return errors.New("expected an object")
	}
	return nil
}

// Bound the decimal and exponent before exact rational parsing.
var decimalInteger = regexp.MustCompile(`^[+-]?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]{1,3})?$`)

func exactInteger(v any) (int64, bool) {
	var raw string
	switch n := v.(type) {
	case json.Number:
		raw = n.String()
	case string:
		raw = strings.TrimSpace(n)
	case float64:
		raw = strconv.FormatFloat(n, 'g', -1, 64)
	default:
		return 0, false
	}
	if len(raw) > 128 || !decimalInteger.MatchString(raw) {
		return 0, false
	}
	if !strings.ContainsAny(raw, ".eE") {
		n, err := strconv.ParseInt(raw, 10, 64)
		return n, err == nil && n >= -(1<<53-1) && n <= 1<<53-1
	}
	n, ok := new(big.Rat).SetString(raw)
	if !ok || !n.IsInt() || !n.Num().IsInt64() {
		return 0, false
	}
	i := n.Num().Int64()
	return i, i >= -(1<<53-1) && i <= 1<<53-1
}

func contains(list []string, s string) bool { return slices.Contains(list, s) }
