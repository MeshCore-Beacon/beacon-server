// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
)

func TestSearchFoldIgnoresAccentsCaseAndSpace(t *testing.T) {
	for in, want := range map[string]string{
		"  Göteborg ": "goteborg",
		"MONTRÉAL":    "montreal",
		"Ottawa":      "ottawa",
		"":            "",
	} {
		if got := searchFold(in); got != want {
			t.Errorf("searchFold(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCanonicalAreaSetSortsUppercasesAndDedupes(t *testing.T) {
	in := []string{" yow", "YUL", "yow ", "ARN"}
	got := canonicalAreaSet(in)
	if want := []string{"ARN", "YOW", "YUL"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if in[0] != " yow" {
		t.Fatal("input slice was modified")
	}
}

func TestFiniteNumberAcceptsOnlyFiniteJSONNumbers(t *testing.T) {
	for _, tc := range []struct {
		in   any
		want float64
		ok   bool
	}{
		{json.Number("1.5"), 1.5, true},
		{json.Number("-3"), -3, true},
		{json.Number("1e999"), 0, false},
		{json.Number("not"), 0, false},
		{1.5, 0, false}, // decoded without UseNumber: not a trusted read value
		{nil, 0, false},
	} {
		got, ok := finiteNumber(tc.in)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Errorf("finiteNumber(%v) = %v, %v; want %v, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestAddSignalAveragesNeverInventsAValue(t *testing.T) {
	row := map[string]any{
		"rssiSum": json.Number("-300"), "rssiSamples": json.Number("3"),
		"snrSum": json.Number("10"), "snrSamples": json.Number("0"),
	}
	addSignalAverages(row)
	if row["rssiAvg"] != float64(-100) {
		t.Errorf("rssiAvg = %v", row["rssiAvg"])
	}
	if v, ok := row["snrAvg"]; !ok || v != nil {
		t.Errorf("zero samples must give an explicit null average, got %v (present %v)", v, ok)
	}
	bare := map[string]any{"count": json.Number("2")}
	addSignalAverages(bare)
	if _, ok := bare["rssiAvg"]; ok {
		t.Error("added an average to a row without samples")
	}
	addSignalAverages([]any{}) // not a row: ignored
}

func TestNormalizeTimeValue(t *testing.T) {
	for _, tc := range []struct {
		key  string
		in   any
		want any
	}{
		{"lastSeen", json.Number("1700000000123"), "2023-11-14T22:13:20.123Z"},
		{"since", float64(0), "1970-01-01T00:00:00Z"},
		{"lastPacketAt", json.Number("0"), nil},
		{"count", json.Number("1700000000123"), json.Number("1700000000123")},
		{"lastSeen", "already text", "already text"},
		{"lastSeen", 1.5, 1.5},
		{"lastSeen", json.Number("99999999999999999"), json.Number("99999999999999999")},
	} {
		if got := normalizeTimeValue(tc.key, tc.in); got != tc.want {
			t.Errorf("normalizeTimeValue(%q, %v) = %v, want %v", tc.key, tc.in, got, tc.want)
		}
	}
}

func TestProjectionFields(t *testing.T) {
	if keys, err := projectionFields("", false); keys != nil || err != nil {
		t.Fatalf("empty spec: %v, %v", keys, err)
	}
	keys, err := projectionFields(" lastSeen, iata ", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"lastSeen", "iata", "id", "name", "displayName", "nodeTypeName"} {
		if !keys[k] {
			t.Errorf("missing %s in %v", k, keys)
		}
	}
	for _, spec := range []string{"a-b", "1x", "a,,b", strings.Repeat("x", 41)} {
		if _, err := projectionFields(spec, false); err == nil {
			t.Errorf("accepted %q", spec)
		}
	}
	if _, err := projectionFields("id", true); err == nil {
		t.Error("accepted fields with summaryOnly")
	}
}

func TestClipTextCountsRunes(t *testing.T) {
	if got := clipText("åäöxyz", 3); got != "åäö…" {
		t.Errorf("got %q", got)
	}
	if got := clipText("abc", 3); got != "abc" {
		t.Errorf("got %q", got)
	}
}

func TestUsableRESTCursor(t *testing.T) {
	for _, tc := range []struct {
		page map[string]any
		want bool
	}{
		{map[string]any{"nextPageCursor": "abc"}, true},
		{map[string]any{"nextPageCursor": ""}, false},
		{map[string]any{"nextCursor": json.Number("42")}, true},
		{map[string]any{"nextCursor": json.Number("0")}, false},
		{map[string]any{"nextCursor": json.Number("1.5")}, false},
		{map[string]any{}, false},
	} {
		if got := usableRESTCursor(tc.page); got != tc.want {
			t.Errorf("usableRESTCursor(%v) = %v", tc.page, got)
		}
	}
}

func TestValidField(t *testing.T) {
	for _, tc := range []struct {
		kind fieldKind
		in   any
		want bool
	}{
		{textField, "x", true},
		{textField, "  ", false},
		{stringField, "", true},
		{integerField, json.Number("-5"), true},
		{integerField, json.Number("1.5"), false},
		{countField, json.Number("0"), true},
		{countField, json.Number("-1"), false},
		{booleanField, false, true},
		{booleanField, "false", false},
		{objectField, map[string]any{"a": 1}, true},
		{objectField, map[string]any{}, false},
		{rowsField, nil, true},
		{rowsField, []any{map[string]any{"a": 1}}, true},
		{rowsField, []any{"x"}, false},
		{stringsField, []any{"YOW"}, true},
		{stringsField, []any{""}, false},
	} {
		if got := validField(tc.in, tc.kind); got != tc.want {
			t.Errorf("validField(%v, %d) = %v", tc.in, tc.kind, got)
		}
	}
}

func TestNormalizeInputTrimsAndRejectsBlankRequired(t *testing.T) {
	tool := testTool(t, "beacon_get_node")
	in := &getNodeInput{Node: "  Base  ", IATA: " YOW ", Detail: "\tdetailed\n"}
	if err := normalizeInput(tool, in); err != nil {
		t.Fatal(err)
	}
	if in.Node != "Base" || in.IATA != "YOW" || in.Detail != "detailed" {
		t.Errorf("not trimmed: %+v", in)
	}
	if err := normalizeInput(tool, &getNodeInput{Node: "   "}); err == nil || !strings.Contains(err.Error(), "node must not be empty") {
		t.Errorf("blank required node: %v", err)
	}
	if err := normalizeInput(tool, &getNodeInput{Node: "x", IATA: "   "}); err != nil {
		t.Errorf("blank optional iata rejected: %v", err)
	}
}

func TestMinLevelHandlerDropsLowerLevels(t *testing.T) {
	var buf bytes.Buffer
	base := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	logger := slog.New(minLevelHandler{base, slog.LevelWarn}).With("component", "mcp").WithGroup("sdk")
	logger.Info("resource updated notification sent")
	logger.Warn("handler returned both content and inputRequests")
	out := buf.String()
	if strings.Contains(out, "resource updated") || !strings.Contains(out, "inputRequests") || !strings.Contains(out, "component=mcp") {
		t.Fatalf("unexpected log output: %q", out)
	}
	if (minLevelHandler{base, slog.LevelWarn}).Enabled(context.Background(), slog.LevelInfo) {
		t.Fatal("Info enabled below the minimum")
	}
}

func TestNumberPointer(t *testing.T) {
	if p := numberPointer(json.Number("45.25")); p == nil || *p != 45.25 {
		t.Errorf("45.25: %v", p)
	}
	for _, v := range []any{json.Number("1e999"), json.Number("x"), 45.25, "45.25", nil} {
		if p := numberPointer(v); p != nil {
			t.Errorf("numberPointer(%#v) = %v, want nil", v, *p)
		}
	}
}

func TestCheckRESTFieldsRequiresEachFieldAndNormalisesNilSlices(t *testing.T) {
	required := fields{"id": textField, "areas": rowsField}
	changed := false
	row := map[string]any{"id": "a", "areas": nil}
	if !checkRESTFields(row, required, &changed) {
		t.Fatal("rejected a valid row")
	}
	if !changed || row["areas"] == nil || len(row["areas"].([]any)) != 0 {
		t.Errorf("nil slice not normalised: %v, changed=%v", row["areas"], changed)
	}
	for _, bad := range []map[string]any{
		{},
		{"id": "a"},                   // required field absent, not merely nil
		{"id": " ", "areas": []any{}}, // blank text
		{"id": "a", "areas": "x"},     // wrong kind
	} {
		changed = false
		if checkRESTFields(bad, required, &changed) {
			t.Errorf("accepted %v", bad)
		}
	}
}

func TestCheckRESTRows(t *testing.T) {
	required := fields{"id": integerField}
	changed := false
	rows, ok := checkRESTRows(nil, required, &changed)
	if !ok || rows == nil || len(rows) != 0 || !changed {
		t.Errorf("nil list: %v, %v, changed=%v", rows, ok, changed)
	}
	changed = false
	rows, ok = checkRESTRows([]any{map[string]any{"id": json.Number("1")}}, required, &changed)
	if !ok || len(rows) != 1 || changed {
		t.Errorf("valid list: %v, %v, changed=%v", rows, ok, changed)
	}
	for _, bad := range []any{
		map[string]any{"id": json.Number("1")}, // object instead of list
		[]any{"x"},                             // row is not an object
		[]any{map[string]any{"id": "1"}},       // wrong field kind
		[]any{map[string]any{"id": json.Number("1")}, map[string]any{}}, // one bad row
	} {
		if _, ok := checkRESTRows(bad, required, &changed); ok {
			t.Errorf("accepted %v", bad)
		}
	}
}

func TestCompactResultDataDropsBulkAndClipsTextWithoutMutating(t *testing.T) {
	long := strings.Repeat("x", conciseStringMax+50)
	in := map[string]any{
		"id":         "a",
		"rawPayload": "00ff",
		"metadata":   map[string]any{"k": "v"},
		"name":       long,
		"items": []any{
			map[string]any{"content": long, "parsedPayload": map[string]any{}},
		},
	}
	out := compactResultData("", in).(map[string]any)
	if _, ok := out["rawPayload"]; ok {
		t.Error("kept rawPayload")
	}
	if _, ok := out["metadata"]; ok {
		t.Error("kept metadata")
	}
	if out["name"] != long {
		t.Error("clipped a field that is not long text")
	}
	item := out["items"].([]any)[0].(map[string]any)
	if _, ok := item["parsedPayload"]; ok {
		t.Error("kept nested parsedPayload")
	}
	if got := item["content"].(string); got != clipText(long, conciseStringMax) {
		t.Errorf("content not clipped to %d runes", conciseStringMax)
	}
	if _, ok := in["rawPayload"]; !ok || in["items"].([]any)[0].(map[string]any)["content"] != long {
		t.Fatal("input was modified")
	}
}

func TestCompactOversizedResultOnlyShortensUnpagedLists(t *testing.T) {
	rows := make([]any, 2000)
	for i := range rows {
		rows[i] = map[string]any{"id": i, "name": strings.Repeat("n", 100)}
	}
	env := &envelope{Status: "ok", Summary: "Rows.", Data: rows}
	got := compactOversizedResult(env)
	if got == nil || got.Page == nil || !got.Page.Truncated || got.Page.HasMore || got.Page.NextCursor != "" {
		t.Fatalf("unpaged list: %+v", got)
	}
	n := len(got.Data.([]any))
	if n == 0 || n >= len(rows) || got.Page.ReturnedCount == nil || *got.Page.ReturnedCount != n {
		t.Fatalf("returned %d rows, count %v", n, got.Page.ReturnedCount)
	}
	if body, _ := json.Marshal(got); len(body) > resultMaxBytes {
		t.Fatalf("still %d bytes", len(body))
	}
	if len(env.Data.([]any)) != len(rows) || env.Page != nil {
		t.Fatal("input envelope was modified")
	}
	// A paged list or a replay checkpoint must be retried with a smaller
	// limit; cutting rows locally would skip them.
	paged := *env
	paged.Page = &pageInfo{HasMore: true, NextCursor: "c"}
	if compactOversizedResult(&paged) != nil {
		t.Error("shortened a paged list")
	}
	checkpoint := *env
	checkpoint.Scope = map[string]any{"nextAfterId": 9}
	if compactOversizedResult(&checkpoint) != nil {
		t.Error("shortened a list with a replay checkpoint")
	}
	if compactOversizedResult(&envelope{Status: "error", Error: &callError{Code: codeInternal, Message: "x"}}) != nil {
		t.Error("compacted an error result")
	}
}
