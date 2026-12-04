// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"errors"
	"testing"
	"time"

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

func TestReadBackWalksNewestFirstAndStopsWhenTimeIsUp(t *testing.T) {
	until := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	since := until.Add(-5 * time.Hour)
	clock := until
	now := func() time.Time { return clock }
	var slices [][2]time.Time
	cost := time.Second
	read := func(from, to time.Time) ([][]byte, error) {
		slices = append(slices, [2]time.Time{from, to})
		clock = clock.Add(cost)
		// The same packet turns up in neighbouring slices.
		return [][]byte{{byte(len(slices))}, {byte(len(slices) + 1)}}, nil
	}
	hashes, covered, err := readBack(since, until, read, now)
	if err != nil || !covered.Equal(since) || len(slices) != 3 || len(hashes) != 4 {
		t.Fatalf("covered %v slices %d hashes %d err %v", covered, len(slices), len(hashes), err)
	}
	if !slices[0][1].Equal(until) || !slices[0][0].Equal(until.Add(-2*time.Hour)) || !slices[2][0].Equal(since) || slices[2][1].Sub(slices[2][0]) != time.Hour {
		t.Errorf("slices: %v", slices)
	}
	if hashes[0][0] != 1 || hashes[3][0] != 4 {
		t.Errorf("order: %v", hashes)
	}

	slices, cost = nil, 5*time.Second
	_, covered, _ = readBack(since, until, read, now)
	if len(slices) != 2 || !covered.Equal(until.Add(-4*time.Hour)) {
		t.Errorf("a slow read went on: %d slices, covered from %v", len(slices), covered)
	}

	full := func(from, to time.Time) ([][]byte, error) {
		out := make([][]byte, reachMaxPackets)
		for i := range out {
			out[i] = []byte{byte(i), byte(i >> 8)}
		}
		return out, nil
	}
	if hashes, covered, _ := readBack(since, until, full, now); len(hashes) != reachMaxPackets || !covered.Equal(until.Add(-2*time.Hour)) {
		t.Errorf("full: %d hashes, covered from %v", len(hashes), covered)
	}
	boom := errors.New("boom")
	if _, _, err := readBack(since, until, func(_, _ time.Time) ([][]byte, error) { return nil, boom }, now); !errors.Is(err, boom) {
		t.Errorf("err: %v", err)
	}
}
