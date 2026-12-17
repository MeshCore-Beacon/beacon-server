// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"testing"
	"time"
)

func TestChoiceReceiptBindsPresentedCandidates(t *testing.T) {
	s, err := newChoiceSigner()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 16, 11, 0, 0, 0, time.UTC)
	args := []byte(`{"node":"Tenhult","onAmbiguous":"ask_user"}`)
	ids := []string{"first", "second"}
	token, err := s.seal("nodeTool", "node", args, ids, now)
	if err != nil {
		t.Fatal(err)
	}
	if target, err := s.open(token, "nodeTool", args, "second", now); err != nil || target != "node" {
		t.Fatalf("valid choice: %q, %v", target, err)
	}
	for _, tc := range []struct {
		name, token, tool, id string
		args                  []byte
		at                    time.Time
	}{
		{"not presented", token, "nodeTool", "third", args, now},
		{"different tool", token, "observerTool", "second", args, now},
		{"changed arguments", token, "nodeTool", "second", []byte(`{"node":"Other"}`), now},
		{"expired", token, "nodeTool", "second", args, now.Add(choiceTTL)},
		{"tampered", "x" + token, "nodeTool", "second", args, now},
		{"legacy unsigned", "node", "nodeTool", "second", args, now},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if target, err := s.open(tc.token, tc.tool, tc.args, tc.id, tc.at); err == nil {
				t.Fatalf("accepted invalid receipt for %q", target)
			}
		})
	}
	other, err := newChoiceSigner()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.open(token, "nodeTool", args, "second", now); err == nil {
		t.Fatal("receipt survived signing key rotation")
	}
}

func TestChoiceReceiptPreservesEarlierSelections(t *testing.T) {
	s, err := newChoiceSigner()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	args := []byte(`{"nodeA":"ridge","nodeB":"hill"}`)
	token, err := s.sealWithSelections("compare", "nodeB", args, []string{"third", "fourth"}, map[string]string{"nodeA": "first"}, now)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := s.read(token, "compare", args, now)
	if err != nil || receipt.Target != "nodeB" || receipt.Selections["nodeA"] != "first" {
		t.Fatalf("receipt: %+v, %v", receipt, err)
	}
	if _, err := s.read(token, "compare", args, now.Add(choiceTTL)); err == nil {
		t.Fatal("expired receipt accepted")
	}
}

func TestSharedChoiceSigningKeyAcrossInstances(t *testing.T) {
	key := [32]byte{1, 2, 3}
	a, err := newChoiceSigner(&key)
	if err != nil {
		t.Fatal(err)
	}
	b, err := newChoiceSigner(&key)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	token, err := a.seal("tool", "node", []byte("caller and filters"), []string{nodeA, nodeB}, now)
	if err != nil {
		t.Fatal(err)
	}
	if target, err := b.open(token, "tool", []byte("caller and filters"), nodeA, now); err != nil || target != "node" {
		t.Fatalf("shared receipt: %q, %v", target, err)
	}
	key[0]++
	rotated, err := newChoiceSigner(&key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rotated.open(token, "tool", []byte("caller and filters"), nodeA, now); err == nil {
		t.Fatal("rotated key accepted an old receipt")
	}
}
