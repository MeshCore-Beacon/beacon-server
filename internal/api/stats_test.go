// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"slices"
	"testing"
)

func TestMissingHours(t *testing.T) {
	series := StatsSeries{Hours: []StatsSeriesHour{{Hour: 1, Status: "complete"}, {Hour: 2, Status: "partial"}, {Hour: 3, Status: "missing"}}}
	if got := series.MissingHours(); !slices.Equal(got, []int64{2, 3}) {
		t.Errorf("missing %v, want the partial and the missing hour", got)
	}
	// An empty list must reach clients as [], not null.
	if got := (StatsSeries{}).MissingHours(); got == nil || len(got) != 0 {
		t.Errorf("no hours: %#v", got)
	}
}
