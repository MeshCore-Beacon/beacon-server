// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"errors"
	"slices"
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func TestReadNewestHalvesAndSaysHowManyItKept(t *testing.T) {
	hashes := make([][]byte, 804)
	var calls []int
	read := func(limit int) func(h [][]byte) ([]int, error) {
		return func(h [][]byte) ([]int, error) {
			calls = append(calls, len(h))
			if len(h) > limit {
				return make([]int, 11), nil
			}
			return make([]int, 10), nil
		}
	}
	rows, kept, err := readNewest(hashes, 10, read(250))
	if err != nil || kept != 201 || len(rows) != 10 || len(calls) != 3 || calls[0] != 804 || calls[1] != 402 || calls[2] != 201 {
		t.Fatalf("kept %d rows %d calls %v err %v", kept, len(rows), calls, err)
	}
	if _, kept, _ := readNewest(hashes[:4], 10, read(250)); kept != 4 {
		t.Errorf("a read that fits was cut to %d", kept)
	}
	// At the floor a read that is still too large is refused, not cut further.
	if _, _, err := readNewest(hashes[:200], 10, read(0)); !errors.Is(err, api.ErrTooMuchTraffic) {
		t.Errorf("err: %v", err)
	}
	boom := errors.New("boom")
	if _, _, err := readNewest(hashes, 10, func([][]byte) ([]int, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Errorf("err: %v", err)
	}
}

func TestCrossingLooksWidenToTheWholeWindow(t *testing.T) {
	for hours, want := range map[int][]int{1: {1}, 3: {3}, 4: {3, 4}, 24: {3, 12, 24}, 48: {3, 12, 48}, 72: {3, 12, 48, 72}} {
		if got := crossingLooks(hours); !slices.Equal(got, want) {
			t.Errorf("crossingLooks(%d) = %v, want %v", hours, got, want)
		}
	}
}
