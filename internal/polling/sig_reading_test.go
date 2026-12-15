// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package polling

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// Readings built and signed by the observer firmware, from its own test suite.
const (
	firmwareTelemetry = `{"v":2,"origin":"Bench","origin_id":"755C4CB9256CA7CDC4ACFDC6CFEEDA849017E5B9F9514E99191BD67E0B0D4276","timestamp":"2025-11-28T14:26:43.000000+00:00","plugin":"meshcore.observer_fw/test","readings":[{"node_id":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","battery_mv":3940,"source":"poll","reply_hops":0,"method":"telemetry","sampled_at":"2025-11-28T14:26:40.000000+00:00","snr":9.2,"rssi":-87,"temperature_c":16.5,"lpp":"0174018a016700a5","tag":1764339990,"packet_hash":"1021324354657687"}],"sig":"b5f168384253d1d51ceb1e04f4f0d125771e975b6cb7573f1fca05d01977ab595e7128e87fe89ef9959c61910a328beabe24982792f5cb5157eb0a6123f46d0b"}`
	firmwareStatus    = `{"v":1,"origin":"Bench","origin_id":"755C4CB9256CA7CDC4ACFDC6CFEEDA849017E5B9F9514E99191BD67E0B0D4276","timestamp":"2025-11-28T14:26:43.000000+00:00","plugin":"meshcore.observer_fw/test","readings":[{"node_id":"0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a","battery_mv":4038,"source":"poll","reply_hops":0,"method":"status","sampled_at":"2025-11-28T14:26:40.000000+00:00","snr":-6.5,"rssi":-101,"stats":{"uptime_secs":788089,"noise_floor":-116,"last_rssi":-114,"last_snr":1.25,"tx_queue":0,"packets_recv":81234,"packets_sent":20276,"recv_flood":76198,"recv_direct":5012,"sent_flood":19211,"sent_direct":1065,"tx_air_secs":18301,"rx_air_secs":73835,"flood_dups":56298,"direct_dups":36,"recv_errors":28074,"err_events":2},"tag":1764339991,"packet_hash":"A0A1A2A3A4A5A6A7"}],"sig":"d1936edeac5e00ab569d60aa157b30f1a2789aa11de25ceadf36d3851c0d0b9d47de7bac7d044b9158d94716b27bcaf9be373b7a3d3b3581e0208fe7bb9b3401"}`
)

func editReading(t *testing.T, src string, edit func(top, reading map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(src), &m); err != nil {
		t.Fatal(err)
	}
	edit(m, m["readings"].([]any)[0].(map[string]any))
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestFirmwareSignedReadingsVerify(t *testing.T) {
	rs, err := ParseReadings([]byte(firmwareTelemetry))
	if err != nil || len(rs) != 1 || !rs[0].Signed {
		t.Fatalf("telemetry: %v %+v", err, rs)
	}
	if r := rs[0]; r.PollRSSI == nil || *r.PollRSSI != -87 || r.PollSNR == nil || *r.PollSNR != 9.2 || r.BatteryMV == nil || *r.BatteryMV != 3940 {
		t.Fatalf("telemetry fields: rssi %v snr %v mv %v", r.PollRSSI, r.PollSNR, r.BatteryMV)
	}
	rs, err = ParseReadings([]byte(firmwareStatus))
	if err != nil || len(rs) != 1 || !rs[0].Signed || rs[0].PollRSSI == nil || *rs[0].PollRSSI != -101 {
		t.Fatalf("status: %v %+v", err, rs)
	}
	// Re-encoded with sorted keys and the id in lower case, both are the same readings.
	for _, src := range []string{firmwareTelemetry, firmwareStatus} {
		raw := editReading(t, src, func(top, _ map[string]any) { top["origin_id"] = strings.ToLower(top["origin_id"].(string)) })
		if rs, err := ParseReadings(raw); err != nil || !rs[0].Signed {
			t.Fatalf("re-encoded: %v", err)
		}
	}
	// What the signature leaves out can change.
	raw := editReading(t, firmwareTelemetry, func(top, r map[string]any) { top["origin"], top["plugin"], r["source"] = "x", "y", "z" })
	if rs, err := ParseReadings(raw); err != nil || !rs[0].Signed {
		t.Fatalf("unsigned fields: %v", err)
	}
}

func TestTamperedSignedReadingIsRefused(t *testing.T) {
	for name, edit := range map[string]func(top, r map[string]any){
		"battery":            func(_, r map[string]any) { r["battery_mv"] = 4100 },
		"battery removed":    func(_, r map[string]any) { delete(r, "battery_mv") },
		"temperature":        func(_, r map[string]any) { r["temperature_c"] = 17.5 },
		"temperature finer":  func(_, r map[string]any) { r["temperature_c"] = 16.54 },
		"temperature a hair": func(_, r map[string]any) { r["temperature_c"] = 16.50000001 },
		"snr a hair finer":   func(_, r map[string]any) { r["snr"] = 9.20000001 },
		"snr":                func(_, r map[string]any) { r["snr"] = 9.3 },
		"rssi":               func(_, r map[string]any) { r["rssi"] = -60 },
		"rssi removed":       func(_, r map[string]any) { delete(r, "rssi") },
		"tag":                func(_, r map[string]any) { r["tag"] = 1764339999 },
		"sampled_at":         func(_, r map[string]any) { r["sampled_at"] = "2025-11-28T14:26:41.000000+00:00" },
		"sampled_at format":  func(_, r map[string]any) { r["sampled_at"] = "2025-11-28T14:26:40Z" },
		"timestamp":          func(top, _ map[string]any) { top["timestamp"] = "2025-11-28T14:26:44.000000+00:00" },
		"node":               func(_, r map[string]any) { r["node_id"] = strings.Repeat("ef", 32) },
		"method":             func(_, r map[string]any) { r["method"] = "status" },
		"lpp":                func(_, r map[string]any) { r["lpp"] = "0174018b016700a5" },
		"packet hash":        func(_, r map[string]any) { r["packet_hash"] = "1021324354657688" },
		"reply hops":         func(_, r map[string]any) { r["reply_hops"] = 1 },
		"reply hops missing": func(_, r map[string]any) { delete(r, "reply_hops") },
		"version":            func(top, _ map[string]any) { top["v"] = 1 },
		"sig null":           func(top, _ map[string]any) { top["sig"] = nil },
		"sig short":          func(top, _ map[string]any) { top["sig"] = "abcd" },
		"second reading": func(top, r map[string]any) {
			top["readings"] = []any{r, r}
		},
		"a null field": func(_, r map[string]any) { r["snr"] = nil },
	} {
		if _, err := ParseReadings(editReading(t, firmwareTelemetry, edit)); !errors.Is(err, ErrReadingSignature) {
			t.Errorf("telemetry %s: %v", name, err)
		}
	}
	for name, edit := range map[string]func(top, r map[string]any){
		"a stat":         func(_, r map[string]any) { r["stats"].(map[string]any)["uptime_secs"] = 1 },
		"last_snr":       func(_, r map[string]any) { r["stats"].(map[string]any)["last_snr"] = 1.5 },
		"stat removed":   func(_, r map[string]any) { delete(r["stats"].(map[string]any), "err_events") },
		"unknown stat":   func(_, r map[string]any) { r["stats"].(map[string]any)["bogus"] = 1 },
		"stats removed":  func(_, r map[string]any) { delete(r, "stats") },
		"v1, no battery": func(_, r map[string]any) { delete(r, "battery_mv") },
	} {
		if _, err := ParseReadings(editReading(t, firmwareStatus, edit)); !errors.Is(err, ErrReadingSignature) {
			t.Errorf("status %s: %v", name, err)
		}
	}
}

// Precision is judged on the number as written, so the same value in another spelling still verifies.
func TestSignedNumberSpellings(t *testing.T) {
	for _, spelling := range []string{"16.50", "1.65e1", "165e-1"} {
		raw := strings.Replace(firmwareTelemetry, `"temperature_c":16.5,`, `"temperature_c":`+spelling+`,`, 1)
		if rs, err := ParseReadings([]byte(raw)); err != nil || !rs[0].Signed {
			t.Errorf("%s: %v", spelling, err)
		}
	}
	// Too long or with a large exponent is refused before any arithmetic.
	for _, spelling := range []string{"16.5e-999999", "165e-100", "16.5" + strings.Repeat("0", 40)} {
		raw := strings.Replace(firmwareTelemetry, `"temperature_c":16.5,`, `"temperature_c":`+spelling+`,`, 1)
		if _, err := ParseReadings([]byte(raw)); !errors.Is(err, ErrReadingSignature) {
			t.Errorf("%s: %v", spelling[:12], err)
		}
	}
	raw := strings.Replace(firmwareStatus, `"last_snr":1.25,`, `"last_snr":1.250000001,`, 1)
	if _, err := ParseReadings([]byte(raw)); !errors.Is(err, ErrReadingSignature) {
		t.Errorf("last_snr a hair finer: %v", err)
	}
}

// A key named twice is refused in a signed message: this parser reads the last one, another may read the first.
func TestSignedMessagesRefuseDuplicateKeys(t *testing.T) {
	dup := strings.Replace(firmwareTelemetry, `"battery_mv":3940,`, `"battery_mv":9999,"battery_mv":3940,`, 1)
	if _, err := ParseReadings([]byte(dup)); !errors.Is(err, ErrReadingSignature) {
		t.Fatalf("reading with a duplicate key: %v", err)
	}
	// The verified field keeps its value while a differently cased copy would be the one stored.
	for _, extra := range []string{`"Battery_mv":9999,`, `"BATTERY_MV":9999,`, `"\u017fnr":1.0,`} {
		cased := strings.Replace(firmwareTelemetry, `"source":"poll",`, `"source":"poll",`+extra, 1)
		if _, err := ParseReadings([]byte(cased)); !errors.Is(err, ErrReadingSignature) {
			t.Fatalf("reading with %s: %v", extra, err)
		}
	}
	// The same with no lowercase copy: absent in the signed line, present to the struct decoder.
	alone := editReading(t, firmwareTelemetry, func(_, r map[string]any) { delete(r, "source"); r["Source"] = "poll" })
	if _, err := ParseReadings(alone); !errors.Is(err, ErrReadingSignature) {
		t.Fatalf("reading with a capitalised key: %v", err)
	}
	dupClaim := strings.Replace(firmwareClaim, `"community": true,`, `"community": false, "community": true,`, 1)
	if _, err := ParseClaim([]byte(dupClaim)); !errors.Is(err, ErrClaimSignature) {
		t.Fatalf("claim with a duplicate key: %v", err)
	}
	for in, want := range map[string]bool{
		`{"a":1,"b":{"a":2},"c":[{"a":3},{"a":4}]}`: false,
		`{"a":1,"a":2}`:                 true,
		`{"x":{"k":1,"k":2}}`:           true,
		`{"x":[{"k":1},{"k":1,"k":1}]}`: true,
		`{"a":"a","b":"a"}`:             false,
	} {
		if got := hasDuplicateKeys([]byte(in)); got != want {
			t.Errorf("hasDuplicateKeys(%s) = %v", in, got)
		}
	}
}

// Firmware that does not sign readings is handled as before, and an out-of-range rssi is left out.
func TestUnsignedReadingStillParses(t *testing.T) {
	raw := editReading(t, firmwareTelemetry, func(top, r map[string]any) { delete(top, "sig"); r["rssi"] = 12; r["temperature_c"] = 16.54 })
	rs, err := ParseReadings(raw)
	if err != nil || rs[0].Signed || rs[0].PollRSSI != nil {
		t.Fatalf("%v signed %v rssi %v", err, rs[0].Signed, rs[0].PollRSSI)
	}
}
