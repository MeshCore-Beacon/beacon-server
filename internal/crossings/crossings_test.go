// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package crossings

import (
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
)

var (
	now  = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	west = Point{47.6, -122.3}
	east = Point{46.6, -120.5}

	obsSEA = uuid.UUID{0: 9, 15: 1}
	obsYKM = uuid.UUID{0: 9, 15: 2}

	hA1 = []byte{0xa1, 1, 1} // West Hub
	hA2 = []byte{0xa2, 2, 2} // Pass West
	hB1 = []byte{0xb1, 1, 1} // Pass East
	hB2 = []byte{0xb2, 2, 2} // East Hub
)

func node(side, n byte, name string, prefix []byte, p Point) Node {
	return Node{ID: uuid.UUID{0: side, 15: n}, Name: name, Type: 2, Prefix: prefix, Pos: p, Located: true}
}

func westNodes() []Node {
	var out []Node
	for i := byte(0); i < 20; i++ {
		out = append(out, node(1, i, "w", []byte{0x41, i, 0}, Point{west.Lat + float64(i)*0.001, west.Lon}))
	}
	return append(out,
		node(1, 100, "West Hub", hA1, west),
		node(1, 101, "Pass West", hA2, Point{west.Lat + 0.05, west.Lon}),
		node(1, 102, "Twin W", []byte{0xee, 1, 1}, west))
}

func eastNodes() []Node {
	var out []Node
	for i := byte(0); i < 20; i++ {
		out = append(out, node(2, i, "e", []byte{0x42, i, 0}, Point{east.Lat + float64(i)*0.001, east.Lon}))
	}
	return append(out,
		node(2, 100, "Pass East", hB1, Point{east.Lat + 0.05, east.Lon}),
		node(2, 101, "East Hub", hB2, east),
		node(2, 102, "Twin E", []byte{0xee, 2, 2}, east))
}

func observers() map[uuid.UUID]Observer {
	return map[uuid.UUID]Observer{
		obsSEA: {Name: "sea", Pos: west, Located: true},
		obsYKM: {Name: "ykm", Pos: east, Located: true},
	}
}

func path(hops ...[]byte) []byte {
	var out []byte
	for _, h := range hops {
		out = append(out, h...)
	}
	return out
}

func row(packet, iata string, size, hops int, p []byte) Observation {
	o := Observation{Packet: packet, IATA: iata, HashSize: size, HopCount: hops, Path: p, Observer: obsSEA}
	if iata == "YKM" {
		o.Observer = obsYKM
	}
	return o
}

func traffic() []Observation {
	return []Observation{
		row("p1", "SEA", 3, 1, path(hA1)),
		row("p1", "YKM", 3, 4, path(hA1, hA2, hB1, hB2)),
		row("p1", "YKM", 3, 3, path(hA1, hA2, hB1)),
		row("p2", "SEA", 3, 0, nil),
		row("p2", "YKM", 3, 3, path(hA2, hB1, hB2)),
		row("p3", "YKM", 3, 0, nil),
		row("p3", "SEA", 3, 3, path(hB2, hB1, hA2)),
		row("p4", "SEA", 3, 2, path(hA1, hA2)),
		row("p4", "YKM", 3, 2, path(hB1, hB2)),
	}
}

func analyze(rows []Observation, nodes []Node, obs map[uuid.UUID]Observer) *api.Crossings {
	return Analyze(Input{SideA: []string{"SEA"}, SideB: []string{"YKM"}, Since: now.Add(-24 * time.Hour), Until: now,
		Nodes: nodes, Observers: obs, Rows: rows})
}

func all() []Node { return append(westNodes(), eastNodes()...) }

func repeater(list []api.CrossingRepeater, name string) *api.CrossingRepeater {
	for i := range list {
		if list[i].Name == name {
			return &list[i]
		}
	}
	return nil
}

func TestCountsBridgesAndRepeatersPerPacket(t *testing.T) {
	got := analyze(traffic(), all(), observers())
	if got.CrossingPackets != 4 || got.AToB != 2 || got.BToA != 1 || got.UnclearDirection != 1 {
		t.Fatalf("funnel: %+v", got)
	}
	if got.PacketsWithMatchedPaths != 3 || got.PacketsWithCrossingStepSeen != 3 {
		t.Errorf("matched %d, step seen %d", got.PacketsWithMatchedPaths, got.PacketsWithCrossingStepSeen)
	}
	if len(got.Bridges) != 2 || got.Bridges[0].From.Name != "Pass West" || got.Bridges[0].To.Name != "Pass East" ||
		got.Bridges[0].Packets != 2 || got.Bridges[0].Share != 0.667 || got.Bridges[1].From.Name != "Pass East" || got.Bridges[1].Packets != 1 {
		t.Errorf("bridges: %+v", got.Bridges)
	}
	if got.Bridges[0].Km == nil || *got.Bridges[0].Km <= 100 {
		t.Errorf("bridge km: %v", got.Bridges[0].Km)
	}
	cp := got.CrossingPoints
	if len(cp) != 2 || cp[0].Name != "Pass East" || cp[0].Packets != 2 || cp[0].Share != 0.667 || cp[1].Name != "Pass West" || cp[1].Packets != 1 || cp[1].Share != 0.333 {
		t.Errorf("crossing points: %+v", cp)
	}
	if cp[0].Role != "first hop on the far side" {
		t.Errorf("role: %q", cp[0].Role)
	}
	if got.LastHopsBeforeCrossing[0].Name != "Pass West" {
		t.Errorf("last hops: %+v", got.LastHopsBeforeCrossing)
	}
	if got.ShareOf["bridges"] != "packetsWithCrossingStepSeen" || got.ShareOf["repeaters"] != "packetsWithMatchedPaths" {
		t.Errorf("shareOf: %v", got.ShareOf)
	}
	pw, pe, hub := repeater(got.Repeaters, "Pass West"), repeater(got.Repeaters, "Pass East"), repeater(got.Repeaters, "West Hub")
	if pw == nil || pe == nil || hub == nil || pw.Packets != 3 || pw.Side != "A" || pe.Packets != 3 || pe.Side != "B" || hub.Packets != 1 {
		t.Errorf("repeaters: %+v", got.Repeaters)
	}
	if got.HopsMatchedShare != 1 {
		t.Errorf("hops matched share: %v", got.HopsMatchedShare)
	}
	// Ties rank by name, so the answer is the same on every run.
	if got.Repeaters[0].Name != "East Hub" || got.Repeaters[1].Name != "Pass East" || got.Repeaters[2].Name != "Pass West" {
		t.Errorf("tie order: %+v", got.Repeaters)
	}
	if got.Notes[0] != NoteMethod || got.Notes[1] != NoteEssential || len(got.Notes) != 2 {
		t.Errorf("notes: %v", got.Notes)
	}
}

func TestSharedHashIsNeverGuessed(t *testing.T) {
	rows := []Observation{
		row("p1", "SEA", 1, 0, nil),
		row("p1", "YKM", 1, 3, []byte{0xee, 0xb1, 0xb2}),
	}
	got := analyze(rows, all(), observers())
	if repeater(got.Repeaters, "Twin W") != nil || repeater(got.Repeaters, "Twin E") != nil {
		t.Errorf("a shared hash was matched: %+v", got.Repeaters)
	}
	if got.HopsRead != 3 || got.HopsMatched != 2 || len(got.Bridges) != 0 {
		t.Errorf("read %d matched %d bridges %v", got.HopsRead, got.HopsMatched, got.Bridges)
	}
}

func TestMapHasTheLinksUsedAndNumbersCrossingPointsFirst(t *testing.T) {
	got := analyze(traffic(), all(), observers())
	if got.Map == nil {
		t.Fatal("no map")
	}
	name := map[uuid.UUID]string{}
	for _, n := range got.Map.Nodes {
		name[n.ID] = n.Name
	}
	link := func(a, b string) *api.CrossingMapLink {
		for i, l := range got.Map.Links {
			if (name[l.From] == a && name[l.To] == b) || (name[l.From] == b && name[l.To] == a) {
				return &got.Map.Links[i]
			}
		}
		return nil
	}
	if l := link("Pass West", "Pass East"); l == nil || l.Packets != 3 || !l.Crossing {
		t.Errorf("pass link: %+v", l)
	}
	if l := link("West Hub", "Pass West"); l == nil || l.Crossing {
		t.Errorf("hub link: %+v", l)
	}
	if got.Map.Links[0].Crossing != true {
		t.Errorf("crossing links come first: %+v", got.Map.Links)
	}
	first := got.Map.Nodes[0]
	if first.Label != 1 || first.Name != "Pass East" || first.Side != "B" || first.Crossings != 2 {
		t.Errorf("label 1: %+v", first)
	}
}

func TestRepeaterFarFromBothSidesIsNeverMatched(t *testing.T) {
	ohio := []byte{0xd0, 1, 1}
	nodes := append(all(), node(1, 200, "Ohio", ohio, Point{40, -83}))
	rows := []Observation{
		row("p1", "SEA", 3, 0, nil),
		row("p1", "YKM", 3, 3, path(hA2, ohio, hB1)),
	}
	got := analyze(rows, nodes, observers())
	if repeater(got.Repeaters, "Ohio") != nil {
		t.Errorf("Ohio matched: %+v", got.Repeaters)
	}
	if got.Map != nil {
		for _, n := range got.Map.Nodes {
			if n.Name == "Ohio" {
				t.Error("Ohio on the map")
			}
		}
	}
	if got.HopsRead != 3 || got.HopsMatched != 2 {
		t.Errorf("read %d matched %d", got.HopsRead, got.HopsMatched)
	}
}

func TestNoBridgeAcrossAnUnmatchedHop(t *testing.T) {
	rows := []Observation{
		row("p1", "SEA", 3, 0, nil),
		row("p1", "YKM", 3, 3, path(hA1, []byte{0xee, 9, 9}, hB1)),
	}
	got := analyze(rows, all(), observers())
	if len(got.Bridges) != 0 || len(got.CrossingPoints) != 0 || got.PacketsWithMatchedPaths != 1 || got.PacketsWithCrossingStepSeen != 0 {
		t.Errorf("%+v", got)
	}
	if len(got.Repeaters) != 2 || got.Repeaters[0].Name != "Pass East" || got.Repeaters[1].Name != "West Hub" {
		t.Errorf("repeaters: %+v", got.Repeaters)
	}
}

func TestSideComesFromWhereTheAreasObserversAre(t *testing.T) {
	// The east area's node list also holds every western node; only the observers place it.
	just := []byte{0xc9, 9, 9}
	nodes := append(append(westNodes(), westNodes()...), eastNodes()...)
	nodes = append(nodes, node(2, 200, "Just East", just, Point{47.0, -120.9}))
	rows := []Observation{
		row("p1", "SEA", 3, 0, nil),
		row("p1", "YKM", 3, 2, path(hA2, just)),
	}
	got := analyze(rows, nodes, observers())
	if len(got.Bridges) != 1 || got.Bridges[0].From.Name != "Pass West" || got.Bridges[0].To.Name != "Just East" {
		t.Fatalf("bridges: %+v", got.Bridges)
	}
	if len(got.Repeaters) != 2 || repeater(got.Repeaters, "Pass West").Side != "A" || repeater(got.Repeaters, "Just East").Side != "B" {
		t.Errorf("sides: %+v", got.Repeaters)
	}
}

func TestWithoutPlacedObserversOnBothSidesNoBridgesAreClaimed(t *testing.T) {
	obs := observers()
	delete(obs, obsYKM)
	got := analyze(traffic(), all(), obs)
	if len(got.Bridges) != 0 || len(got.Repeaters) == 0 {
		t.Errorf("%+v", got)
	}
	if !strings.Contains(strings.Join(got.Notes, " "), "could not be told apart") {
		t.Errorf("notes: %v", got.Notes)
	}
	// A mobile observer places nothing either.
	obs = observers()
	o := obs[obsYKM]
	o.Mobile = true
	obs[obsYKM] = o
	if got := analyze(traffic(), all(), obs); len(got.Bridges) != 0 {
		t.Errorf("a mobile observer placed its area: %+v", got.Bridges)
	}
}

func TestNothingCrossed(t *testing.T) {
	got := analyze(nil, nil, nil)
	if got.CrossingPackets != 0 || got.Bridges == nil || len(got.Bridges) != 0 || got.Repeaters == nil || got.Map != nil || len(got.Notes) != 2 {
		t.Errorf("%+v", got)
	}
	// Heard on one side only: not a crossing.
	if got := analyze([]Observation{row("p1", "SEA", 3, 1, path(hA1))}, all(), observers()); got.CrossingPackets != 0 {
		t.Errorf("one side counted: %+v", got)
	}
}

func TestExtraNotesFollowTheFixedOnes(t *testing.T) {
	got := Analyze(Input{SideA: []string{"SEA"}, SideB: []string{"YKM"}, Since: now, Until: now, Notes: []string{"cut"}})
	if len(got.Notes) != 3 || got.Notes[2] != "cut" || got.Since != now.UnixMilli() {
		t.Errorf("%+v", got)
	}
}

func TestGeo(t *testing.T) {
	if d := DistanceKm(west, east); d < 170 || d > 180 {
		t.Errorf("distance: %v", d)
	}
	for want, to := range map[string]Point{"N": {48.6, -122.3}, "E": {47.6, -120}, "S": {46, -122.3}, "W": {47.6, -124}, "NE": {48.6, -120.8}, "SW": {46.6, -123.8}} {
		if got := Direction(west, to); got != want {
			t.Errorf("direction to %v: %s, want %s", to, got, want)
		}
	}
	if Valid(0, 0) || Valid(91, 0) || !Valid(47, -122) || !Valid(0, 10) {
		t.Error("Valid")
	}
}

func TestReach(t *testing.T) {
	n := node(1, 101, "Pass West", hA2, west)
	north, eastObs, mobile, lost := uuid.UUID{0: 8, 15: 1}, uuid.UUID{0: 8, 15: 2}, uuid.UUID{0: 8, 15: 3}, uuid.UUID{0: 8, 15: 4}
	obs := map[uuid.UUID]Observer{
		obsSEA:  {Name: "sea", Pos: Point{west.Lat + 0.1, west.Lon}, Located: true},
		north:   {Name: "north", Pos: Point{49, -122.3}, Located: true},
		eastObs: {Name: "east", Pos: east, Located: true},
		mobile:  {Name: "car", Pos: Point{30, -100}, Located: true, Mobile: true},
	}
	at := func(packet, iata string, id uuid.UUID, size, hops int, p []byte) Observation {
		return Observation{Packet: packet, IATA: iata, HashSize: size, HopCount: hops, Path: p, Observer: id}
	}
	rows := []Observation{
		at("p1", "SEA", obsSEA, 3, 1, path(hA2)),
		at("p1", "BLI", north, 3, 3, path(hA2, hA1, hB1)),
		at("p1", "YKM", eastObs, 3, 5, path(hA2, hA1, hB1, hB2, hB2)),
		at("p2", "SEA", obsSEA, 3, 2, path(hA2, hA1)),
		at("p2", "YKM", eastObs, 3, 3, path(hA2, hB1, hB2)),
		at("p2", "YKM", mobile, 3, 3, path(hA2, hB1, hB2)),
		at("p2", "YKM", lost, 3, 4, path(hA2, hB1, hB2, hA1)),
		at("p3", "SEA", obsSEA, 3, 1, path(hA1)),             // another first hop
		at("p4", "SEA", obsSEA, 1, 1, []byte{0xa2}),          // a hash size that is shared
		at("p5", "SEA", obsSEA, 3, 2, path(hA1, hA2)),        // on the path, not first
		at("p6", "SEA", obsSEA, 3, 0, nil),                   // heard direct
		at("p7", "SEA", obsSEA, 2, 2, []byte{0xa2, 2, 1, 1}), // two-byte hash, counted
	}
	got := Reach(ReachInput{Node: n, Since: now.Add(-time.Hour), Until: now, Sizes: []int{3, 2}, Rows: rows, Observers: obs})
	if got.Packets != 3 || got.Hearings != 8 {
		t.Fatalf("packets %d hearings %d", got.Packets, got.Hearings)
	}
	if len(got.HashSizesUsed) != 2 || got.HashSizesUsed[0] != 2 {
		t.Errorf("sizes: %v", got.HashSizesUsed)
	}
	if h := got.HopHistogram; len(h) != 5 || h[0].Hops != 1 || h[0].Packets != 1 || h[2].Hops != 3 || h[2].Hearings != 3 || h[2].Packets != 2 {
		t.Errorf("histogram: %+v", h)
	}
	if a := got.Areas[0]; a.IATA != "SEA" || a.Packets != 3 || a.MinHops != 1 || a.MedianHops != 2 || a.Km == nil {
		t.Errorf("areas: %+v", got.Areas)
	}
	var ykm api.NodeReachArea
	for _, a := range got.Areas {
		if a.IATA == "YKM" {
			ykm = a
		}
	}
	if ykm.Packets != 2 || ykm.MinHops != 3 || ykm.MedianHops != 4 || ykm.Km == nil || *ykm.Km < 170 {
		t.Errorf("YKM: %+v", ykm)
	}
	dirs := map[string]api.NodeReachObserver{}
	for _, d := range got.Directions {
		dirs[d.Direction] = d.Observer
	}
	if len(dirs) != 2 || dirs["N"].Name != "north" || dirs["N"].MinHops != 3 || dirs["SE"].Name != "east" || dirs["SE"].MinHops != 3 || dirs["SE"].Packets != 2 {
		t.Errorf("directions: %+v", got.Directions)
	}
	if got.FarthestKm == nil || *got.FarthestKm != dirs["SE"].Km || len(got.Observers) != 3 || got.Observers[0].Name != "east" {
		t.Errorf("farthest %v observers %+v", got.FarthestKm, got.Observers)
	}

	capped := Reach(ReachInput{Node: n, Since: now, Until: now, MaxHops: 2, Sizes: []int{3}, Rows: rows, Observers: obs})
	if capped.Packets != 2 || capped.Hearings != 2 || capped.MaxHops != 2 || len(capped.Directions) != 1 {
		t.Errorf("capped: %+v", capped)
	}
	if none := Reach(ReachInput{Node: n, Since: now, Until: now}); none.Packets != 0 || none.Areas == nil || none.Directions == nil || len(none.Notes) != 2 {
		t.Errorf("none: %+v", none)
	}
}

func TestUsableSizes(t *testing.T) {
	n := node(1, 1, "n", []byte{0xa2, 2, 2, 9}, west)
	rivals := []Node{
		node(1, 2, "same byte", []byte{0xa2, 7, 7, 7}, Point{west.Lat + 0.2, west.Lon}),
		node(1, 3, "far twin", []byte{0xa2, 2, 2, 1}, Point{40, -83}),
		node(1, 1, "itself", []byte{0xa2, 2, 2, 9}, west),
	}
	if got := UsableSizes(n, rivals); len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Errorf("sizes: %v", got)
	}
	unplaced := Node{ID: uuid.UUID{15: 9}, Prefix: []byte{0xa2, 2, 2, 1}}
	if got := UsableSizes(n, append(rivals, unplaced)); len(got) != 0 {
		t.Errorf("a rival with no position still shares the hash: %v", got)
	}
	if got := UsableSizes(n, nil); len(got) != 3 {
		t.Errorf("alone: %v", got)
	}
}
