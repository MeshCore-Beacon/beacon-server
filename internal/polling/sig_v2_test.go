// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package polling

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// Messages in the v2 signed formats (poll firmware from 2026-12-03), from the firmware's own test suite: a claim,
// a telemetry reading of a requested target and a status reading of the operator's own.
const (
	firmwareClaimV2     = `{"v": 2, "origin": "Bench", "origin_id": "2152F8D19B791D24453242E15F2EAB6CB7CFFA7B6A5ED30097960E069881DB12", "timestamp": "2025-11-28T14:26:40.000000+00:00", "plugin": "meshcore.observer_fw/test", "policy_version": "p1", "community": true, "accepts_requests": true, "request_slots": 3, "max_slots": 6, "poll_url": "live.meshcore.ca", "poll_key": "22fc297792f0b6ffc0bfcfdb7edb0c0aa14e025a365ec0e342e86e3829cb74b6", "nodes": [{"node_id": "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd", "reply_hops": 0, "via": null, "key": "own", "snr": null, "state": "ok", "access": "guest", "misses": 0, "last_attempt": null, "last_ok": null}, {"node_id": "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a", "reply_hops": 0, "via": null, "key": "password", "snr": null, "requested": true, "state": "ok", "access": "read_only", "misses": 3, "last_attempt": null, "last_ok": null}, {"node_id": "abababababababababababababababababababababababababababababababab", "reply_hops": 0, "via": null, "key": "own", "snr": null, "state": "admin_stop", "misses": 12, "last_attempt": null, "last_ok": null}], "sig": "8b07345ae07cbf3eb4769ba22366a24ac4905b60a2d691c438cd6e1a22a097cf45f8edadbefb5d02f65a17f15eb2ed46516bcacc957b7e3b46ab1cd9eeebbe06"}`
	firmwareTelemetryV2 = `{"v":2,"origin":"Bench","origin_id":"2152F8D19B791D24453242E15F2EAB6CB7CFFA7B6A5ED30097960E069881DB12","timestamp":"2025-11-28T14:26:43.000000+00:00","plugin":"meshcore.observer_fw/test","readings":[{"node_id":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd","battery_mv":3940,"source":"poll","reply_hops":0,"method":"telemetry","sampled_at":"2025-11-28T14:26:40.000000+00:00","snr":9.2,"rssi":-87,"temperature_c":16.5,"lpp":"0174018a016700a5","tag":1764339990,"packet_hash":"1021324354657687","poll_key":"22fc297792f0b6ffc0bfcfdb7edb0c0aa14e025a365ec0e342e86e3829cb74b6","access":"read_only","key":"password","requested":true}],"sig":"ec6eaf01839d4bb6d97bac2fee7f2b358a670bed6e2ef1bd19ba8ab65c1bde6db417e9a434184b15b345837baa41429889bd80dba75e9d6c24d26f4056333709"}`
	firmwareStatusV2    = `{"v":1,"origin":"Bench","origin_id":"2152F8D19B791D24453242E15F2EAB6CB7CFFA7B6A5ED30097960E069881DB12","timestamp":"2025-11-28T14:26:43.000000+00:00","plugin":"meshcore.observer_fw/test","readings":[{"node_id":"0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a","battery_mv":4038,"source":"poll","reply_hops":0,"method":"status","sampled_at":"2025-11-28T14:26:40.000000+00:00","snr":-6.5,"rssi":-101,"stats":{"uptime_secs":788089,"noise_floor":-116,"last_rssi":-114,"last_snr":1.25,"tx_queue":0,"packets_recv":81234,"packets_sent":20276,"recv_flood":76198,"recv_direct":5012,"sent_flood":19211,"sent_direct":1065,"tx_air_secs":18301,"rx_air_secs":73835,"flood_dups":56298,"direct_dups":36,"recv_errors":28074,"err_events":2},"tag":1764339991,"packet_hash":"A0A1A2A3A4A5A6A7","poll_key":"22fc297792f0b6ffc0bfcfdb7edb0c0aa14e025a365ec0e342e86e3829cb74b6","requested":false}],"sig":"f4cbef22d405b8d9417a46619413d7193679cb0784807090c7dc160c3551cb0ca240f27b45a53f0e422a91a7b808543447a0db9408fa1f0ba39e2ab43dd1470f"}`
	firmwarePollKey     = "22fc297792f0b6ffc0bfcfdb7edb0c0aa14e025a365ec0e342e86e3829cb74b6"
)

func editClaimV2(t *testing.T, src string, edit func(m map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(src), &m); err != nil {
		t.Fatal(err)
	}
	edit(m)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestV2ReadingsVerify(t *testing.T) {
	for name, src := range map[string]string{"requested": firmwareTelemetryV2, "own": firmwareStatusV2} {
		rs, err := ParseReadings([]byte(src))
		if err != nil || len(rs) != 1 || !rs[0].Signed {
			t.Fatalf("%s: %v %+v", name, err, rs)
		}
		if got := rs[0].Requested; got == nil || *got != (name == "requested") {
			t.Errorf("%s: requested %v", name, got)
		}
		// Re-encoded, with the ids in the other case, it is the same reading.
		raw := editReading(t, src, func(top, r map[string]any) {
			top["origin_id"] = strings.ToLower(top["origin_id"].(string))
			r["poll_key"] = strings.ToUpper(r["poll_key"].(string))
		})
		if rs, err := ParseReadings(raw); err != nil || !rs[0].Signed {
			t.Errorf("%s re-encoded: %v", name, err)
		}
	}
}

func TestV2ReadingFieldsAreBound(t *testing.T) {
	for name, edit := range map[string]func(top, r map[string]any){
		"poll_key changed":   func(_, r map[string]any) { r["poll_key"] = strings.Repeat("ab", 32) },
		"poll_key removed":   func(_, r map[string]any) { delete(r, "poll_key") },
		"access changed":     func(_, r map[string]any) { r["access"] = "guest" },
		"key changed":        func(_, r map[string]any) { r["key"] = "own" },
		"requested flipped":  func(_, r map[string]any) { r["requested"] = false },
		"requested removed":  func(_, r map[string]any) { delete(r, "requested") },
		"reply_hops removed": func(_, r map[string]any) { delete(r, "reply_hops") },
		"access alone":       func(_, r map[string]any) { delete(r, "key") },
		"key alone":          func(_, r map[string]any) { delete(r, "access") },
		"access unknown":     func(_, r map[string]any) { r["access"] = "admin" },
		"key shared":         func(_, r map[string]any) { r["key"] = "shared" },
		"access not text":    func(_, r map[string]any) { r["access"] = []any{"guest"} },
		"key null":           func(_, r map[string]any) { r["key"] = nil },
		"poll_key short":     func(_, r map[string]any) { r["poll_key"] = "abcd" },
		"poll_key null":      func(_, r map[string]any) { r["poll_key"] = nil },
		"requested number":   func(_, r map[string]any) { r["requested"] = 1 },
		"also a binding":     func(top, _ map[string]any) { top["poll_key_sig"] = strings.Repeat("0", 128) },
		"also a claim":       func(top, _ map[string]any) { top["nodes"] = []any{} },
	} {
		if _, err := ParseReadings(editReading(t, firmwareTelemetryV2, edit)); !errors.Is(err, ErrReadingSignature) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A reading signed in an older format cannot be given the newer fields.
func TestV2FieldsAddedToAnOlderReadingAreRefused(t *testing.T) {
	for name, edit := range map[string]func(top, r map[string]any){
		"poll_key":        func(_, r map[string]any) { r["poll_key"] = firmwarePollKey },
		"requested false": func(_, r map[string]any) { r["requested"] = false },
		"access and key":  func(_, r map[string]any) { r["access"], r["key"] = "read_only", "own" },
	} {
		for build, src := range map[string]string{"12-01": firmwareLocalStatus, "older": firmwareStatus} {
			if _, err := ParseReadings(editReading(t, src, edit)); !errors.Is(err, ErrReadingSignature) {
				t.Errorf("%s on %s build: %v", name, build, err)
			}
		}
	}
}

// reply_hops is optional: a reading signed without it verifies.
func TestSignedReadingWithoutReplyHops(t *testing.T) {
	pub, priv := testKey(7)
	obs, id := hex.EncodeToString(pub), strings.Repeat("cd", 32)
	stamp, sampled := "2025-11-28T14:26:43.000000+00:00", "2025-11-28T14:26:40.000000+00:00"
	// battery_mv, then temperature, snr, rssi, reply_hops, tag, packet_hash, lpp and stats all absent.
	line := strings.Join([]string{"corescope-reading/v2", "2", obs, stamp, id, "telemetry", sampled, "3940",
		"", "", "", "", "", "", "", "", "0", firmwarePollKey, "", ""}, "|")
	raw := `{"v":2,"origin_id":"` + obs + `","timestamp":"` + stamp + `","readings":[{"node_id":"` + id +
		`","battery_mv":3940,"method":"telemetry","sampled_at":"` + sampled + `","poll_key":"` + firmwarePollKey +
		`","requested":false}],"sig":"` + hex.EncodeToString(ed25519.Sign(priv, []byte(line))) + `"}`
	rs, err := ParseReadings([]byte(raw))
	if err != nil || len(rs) != 1 || !rs[0].Signed || rs[0].Requested == nil || *rs[0].Requested {
		t.Fatalf("%v %+v", err, rs)
	}
}

func TestV2ClaimVerifies(t *testing.T) {
	c, err := ParseClaim([]byte(firmwareClaimV2))
	if err != nil || !c.Signed || c.PollHost != "live.meshcore.ca" || len(c.Nodes) != 3 {
		t.Fatalf("%v %+v", err, c)
	}
	// Reordered, and with fields outside the signature changed, it is the same claim.
	raw := editClaimV2(t, firmwareClaimV2, func(m map[string]any) {
		n := m["nodes"].([]any)
		n[0], n[2] = n[2], n[0]
		m["poll_interval"], m["policy_version"] = 999, "other"
		m["poll_key"] = strings.ToUpper(m["poll_key"].(string))
		node(m, 1)["snr"] = 1.5
	})
	if c, err := ParseClaim(raw); err != nil || !c.Signed {
		t.Fatalf("re-encoded: %v", err)
	}
}

func TestV2ClaimFieldsAreBound(t *testing.T) {
	for name, edit := range map[string]func(m map[string]any){
		"poll_key changed":  func(m map[string]any) { m["poll_key"] = strings.Repeat("ab", 32) },
		"poll_key removed":  func(m map[string]any) { delete(m, "poll_key") },
		"poll_key short":    func(m map[string]any) { m["poll_key"] = "abcd" },
		"poll_key null":     func(m map[string]any) { m["poll_key"] = nil },
		"access changed":    func(m map[string]any) { node(m, 1)["access"] = "read_write" },
		"access added":      func(m map[string]any) { node(m, 2)["access"] = "guest" },
		"access removed":    func(m map[string]any) { delete(node(m, 0), "access") },
		"access unknown":    func(m map[string]any) { node(m, 0)["access"] = "admin" },
		"access null":       func(m map[string]any) { node(m, 0)["access"] = nil },
		"key changed":       func(m map[string]any) { node(m, 1)["key"] = "own" },
		"key unknown":       func(m map[string]any) { node(m, 1)["key"] = "other" },
		"state changed":     func(m map[string]any) { node(m, 0)["state"] = "no_reply" },
		"requested flipped": func(m map[string]any) { node(m, 2)["requested"] = true },
		"also a reading":    func(m map[string]any) { m["readings"] = []any{} },
		"also a binding":    func(m map[string]any) { m["poll_key_sig"] = strings.Repeat("0", 128) },
	} {
		if _, err := ParseClaim(editClaimV2(t, firmwareClaimV2, edit)); !errors.Is(err, ErrClaimSignature) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A v1 claim does not sign the key kind, and cannot be given the v2 fields.
func TestV1ClaimStillVerifiesWithoutV2Fields(t *testing.T) {
	if c, err := ParseClaim(mutated(t, func(m map[string]any) { node(m, 0)["key"] = "something_new" })); err != nil || !c.Signed {
		t.Fatalf("key kind in a v1 claim: %v", err)
	}
	for name, edit := range map[string]func(m map[string]any){
		"poll_key": func(m map[string]any) { m["poll_key"] = firmwarePollKey },
		"access":   func(m map[string]any) { node(m, 0)["access"] = "read_only" },
	} {
		if _, err := ParseClaim(mutated(t, edit)); !errors.Is(err, ErrClaimSignature) {
			t.Errorf("%s added to a v1 claim: %v", name, err)
		}
	}
}
