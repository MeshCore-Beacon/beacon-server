// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package polling

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// A key binding signed by the observer firmware, from its own test suite. Same observer and key as the v2 readings.
const firmwarePollKeyBinding = `{"v":1,"origin":"Bench","origin_id":"2152F8D19B791D24453242E15F2EAB6CB7CFFA7B6A5ED30097960E069881DB12","timestamp":"2025-11-28T14:26:40.000000+00:00","plugin":"meshcore.observer_fw/test","poll_key":"22fc297792f0b6ffc0bfcfdb7edb0c0aa14e025a365ec0e342e86e3829cb74b6","poll_key_sig":"6a99547566335ee9a57506f3c0a8dfff3cd6cac7f71989c8b9ea11ee68d2c0472f3db69db14e6dd97020bbb2042f5794ef2a4d7c20e09ee453ee0f58c3255b06","sig":"9988bd02f81e9ad1ea53e86b66f49f5fa9bcb4490702f246f582289117aa8c6a8373ea5382060dbfc23e4c36cf8c5f956455c714be3f7cb82973651c77daed08"}`

func editBinding(t *testing.T, edit func(m map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(firmwarePollKeyBinding), &m); err != nil {
		t.Fatal(err)
	}
	edit(m)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestFirmwarePollKeyBindingVerifies(t *testing.T) {
	b, err := ParsePollKeyBinding([]byte(firmwarePollKeyBinding))
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(b.PollKey) != firmwarePollKey || !strings.EqualFold(hex.EncodeToString(b.Observer), "2152F8D19B791D24453242E15F2EAB6CB7CFFA7B6A5ED30097960E069881DB12") {
		t.Fatalf("keys: %x %x", b.Observer, b.PollKey)
	}
	if got := b.Timestamp.UTC().Format("2006-01-02T15:04:05"); got != "2025-11-28T14:26:40" {
		t.Fatalf("timestamp %s", got)
	}
	// Re-encoded with the ids in the other case, it is the same binding.
	raw := editBinding(t, func(m map[string]any) {
		m["origin_id"] = strings.ToLower(m["origin_id"].(string))
		m["poll_key"] = strings.ToUpper(m["poll_key"].(string))
		m["origin"] = "renamed"
	})
	if _, err := ParsePollKeyBinding(raw); err != nil {
		t.Fatalf("re-encoded: %v", err)
	}
}

func TestTamperedPollKeyBindingIsRefused(t *testing.T) {
	var src map[string]any
	_ = json.Unmarshal([]byte(firmwarePollKeyBinding), &src)
	for name, edit := range map[string]func(m map[string]any){
		"another key":         func(m map[string]any) { m["poll_key"] = strings.Repeat("ab", 32) },
		"another observer":    func(m map[string]any) { m["origin_id"] = strings.Repeat("CD", 32) },
		"timestamp":           func(m map[string]any) { m["timestamp"] = "2025-11-28T14:26:41.000000+00:00" },
		"timestamp format":    func(m map[string]any) { m["timestamp"] = "2025-11-28T14:26:40Z" },
		"key sig is node sig": func(m map[string]any) { m["poll_key_sig"] = m["sig"] },
		"node sig is key sig": func(m map[string]any) { m["sig"] = m["poll_key_sig"] },
		"no key sig":          func(m map[string]any) { delete(m, "poll_key_sig") },
		"no node sig":         func(m map[string]any) { delete(m, "sig") },
		"version":             func(m map[string]any) { m["v"] = 2 },
		"version as text":     func(m map[string]any) { m["v"] = "1" },
		"also a reading":      func(m map[string]any) { m["readings"] = []any{} },
		"also a claim":        func(m map[string]any) { m["nodes"] = []any{} },
		"short key":           func(m map[string]any) { m["poll_key"] = "22fc" },
		"key null":            func(m map[string]any) { m["poll_key"] = nil },
	} {
		if _, err := ParsePollKeyBinding(editBinding(t, edit)); !errors.Is(err, ErrPollKeyBinding) {
			t.Errorf("%s: %v", name, err)
		}
	}
	dup := strings.Replace(firmwarePollKeyBinding, `"poll_key":`, `"poll_key":"`+strings.Repeat("ab", 32)+`","poll_key":`, 1)
	if _, err := ParsePollKeyBinding([]byte(dup)); !errors.Is(err, ErrPollKeyBinding) {
		t.Errorf("duplicate key: %v", err)
	}
	if _, err := ParsePollKeyBinding([]byte(`[]`)); !errors.Is(err, ErrPollKeyBinding) {
		t.Errorf("not an object: %v", err)
	}
}

func TestV2ReadingCarriesKeyAndAccess(t *testing.T) {
	rs, err := ParseReadings([]byte(firmwareTelemetryV2))
	if err != nil {
		t.Fatal(err)
	}
	if r := rs[0]; hex.EncodeToString(r.PollKey) != firmwarePollKey || r.Access != "read_only" || r.KeyMode != "password" {
		t.Fatalf("telemetry: %x %q %q", r.PollKey, r.Access, r.KeyMode)
	}
	rs, err = ParseReadings([]byte(firmwareStatusV2))
	if err != nil {
		t.Fatal(err)
	}
	if r := rs[0]; hex.EncodeToString(r.PollKey) != firmwarePollKey || r.Access != "" || r.KeyMode != "" {
		t.Fatalf("status: %x %q %q", r.PollKey, r.Access, r.KeyMode)
	}
	// An older signed reading and an unsigned one name nothing.
	for _, src := range []string{firmwareTelemetry, strings.Replace(firmwareTelemetryV2, `,"sig":"`, `,"x":"`, 1)} {
		rs, err := ParseReadings([]byte(src))
		if err != nil || rs[0].PollKey != nil || rs[0].Access != "" {
			t.Fatalf("no key expected: %v %+v", err, rs)
		}
	}
}
