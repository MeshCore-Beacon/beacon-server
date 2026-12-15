// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package polling

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
)

const firmwareObserverHex = "2152f8d19b791d24453242e15f2eab6cb7cffa7b6a5ed30097960e069881db12"

func pollKeySvc(enabled bool, now time.Time) (*Service, *fakeStore) {
	st := newFakeStore()
	return NewService(st, config.ResolvedPolling{Enabled: enabled}, func() time.Time { return now }, slog.New(slog.DiscardHandler)), st
}

func TestHandlePollKey(t *testing.T) {
	ctx := context.Background()
	signedAt := time.Date(2025, 11, 28, 14, 26, 40, 0, time.UTC)
	raw := []byte(firmwarePollKeyBinding)

	// Retained, so a year old is fine, and the topic may spell the key in either case.
	s, st := pollKeySvc(true, signedAt.Add(365*24*time.Hour))
	s.HandlePollKey(ctx, strings.ToUpper(firmwareObserverHex), raw)
	if len(st.bindings) != 1 || hx(st.bindings[0].PollKey) != firmwarePollKey || hx(st.bindings[0].Observer) != firmwareObserverHex {
		t.Fatalf("stored: %+v", st.bindings)
	}

	for name, tc := range map[string]struct {
		enabled bool
		now     time.Time
		topic   string
		raw     []byte
		blocked bool
	}{
		"polling off":       {false, signedAt, firmwareObserverHex, raw, false},
		"another topic":     {true, signedAt, strings.Repeat("ab", 32), raw, false},
		"dated ahead":       {true, signedAt.Add(-PollKeyFutureMax - time.Second), firmwareObserverHex, raw, false},
		"blocked observer":  {true, signedAt, firmwareObserverHex, raw, true},
		"does not verify":   {true, signedAt, firmwareObserverHex, []byte(strings.Replace(firmwarePollKeyBinding, "22fc", "22fd", 1)), false},
		"not a binding":     {true, signedAt, firmwareObserverHex, []byte(firmwareTelemetryV2), false},
		"empty":             {true, signedAt, firmwareObserverHex, nil, false},
		"oversized garbage": {true, signedAt, firmwareObserverHex, []byte(strings.Repeat("x", 4096)), false},
	} {
		s, st := pollKeySvc(tc.enabled, tc.now)
		st.blocked[firmwareObserverHex] = tc.blocked
		s.HandlePollKey(ctx, tc.topic, tc.raw)
		if len(st.bindings) != 0 {
			t.Errorf("%s: stored %+v", name, st.bindings)
		}
	}

	// Just inside the allowance still counts.
	s, st = pollKeySvc(true, signedAt.Add(-PollKeyFutureMax))
	s.HandlePollKey(ctx, firmwareObserverHex, raw)
	if len(st.bindings) != 1 {
		t.Fatal("binding within the clock allowance was dropped")
	}
}
