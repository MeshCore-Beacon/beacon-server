// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package crossings

import (
	"sort"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
)

const reachObservers = 100 // placed observers listed

// Notes that go out with every reach analysis.
const (
	NoteReachMethod = "A packet counts when its first hop is this repeater: the first hash on a heard flood path is the repeater's own, at a hash size where no other relay near it shares that hash. Hops are counted from the sender, so the repeater itself is hop 1."
	NoteReachLimits = "This shows where packets that went through the repeater first were heard, not everything it can reach: packets are found through observers within 300 km that heard them by way of the repeater, paths with a shared hash are left out, an area with no observer hears nothing, and distances are straight lines to observers, not radio paths."
	// NoteReachShared replaces the result when the hash is shared at every size.
	NoteReachShared = "Another relay near this one shares its path hash at every hash size, so its packets cannot be told apart and nothing was counted."
)

// ReachInput is everything Reach reads.
type ReachInput struct {
	Node         Node
	Since, Until time.Time
	MaxHops      int   // 0 means no limit
	Sizes        []int // hash sizes at which the node's hash is its own
	Rows         []Observation
	Observers    map[uuid.UUID]Observer
	Notes        []string
}

// Reach counts where packets whose first hop is the node were heard, and after how many hops.
func Reach(in ReachInput) *api.NodeReach {
	out := &api.NodeReach{
		Node: place(&in.Node), Since: in.Since.UnixMilli(), Until: in.Until.UnixMilli(), MaxHops: in.MaxHops,
		HashSizesUsed: append([]int{}, in.Sizes...), HopHistogram: []api.NodeReachHops{}, Areas: []api.NodeReachArea{},
		Directions: []api.NodeReachDirection{}, Notes: append([]string{NoteReachMethod, NoteReachLimits}, in.Notes...),
	}
	sort.Ints(out.HashSizesUsed)
	usable := map[int]bool{}
	for _, s := range in.Sizes {
		usable[s] = true
	}

	type tally struct {
		packets map[string]bool
		hops    []int
	}
	add := func(m map[string]*tally, key, packet string, hops int) {
		t := m[key]
		if t == nil {
			t = &tally{packets: map[string]bool{}}
			m[key] = t
		}
		t.packets[packet] = true
		t.hops = append(t.hops, hops)
	}
	packets := map[string]bool{}
	byHops, byArea, byObserver := map[int]*tally{}, map[string]*tally{}, map[uuid.UUID]*tally{}
	observerArea := map[uuid.UUID]string{}
	areaObservers := map[string]map[uuid.UUID]bool{}
	for _, r := range in.Rows {
		size := r.HashSize
		if !usable[size] || r.HopCount < 1 || len(r.Path) < size || len(in.Node.Prefix) < size || string(r.Path[:size]) != string(in.Node.Prefix[:size]) {
			continue
		}
		if in.MaxHops > 0 && r.HopCount > in.MaxHops {
			continue
		}
		out.Hearings++
		packets[r.Packet] = true
		h := byHops[r.HopCount]
		if h == nil {
			h = &tally{packets: map[string]bool{}}
			byHops[r.HopCount] = h
		}
		h.packets[r.Packet] = true
		h.hops = append(h.hops, r.HopCount)
		add(byArea, r.IATA, r.Packet, r.HopCount)
		o := byObserver[r.Observer]
		if o == nil {
			o = &tally{packets: map[string]bool{}}
			byObserver[r.Observer] = o
			observerArea[r.Observer] = r.IATA
		}
		o.packets[r.Packet] = true
		o.hops = append(o.hops, r.HopCount)
		if areaObservers[r.IATA] == nil {
			areaObservers[r.IATA] = map[uuid.UUID]bool{}
		}
		areaObservers[r.IATA][r.Observer] = true
	}
	out.Packets = len(packets)

	for hops, t := range byHops {
		out.HopHistogram = append(out.HopHistogram, api.NodeReachHops{Hops: hops, Packets: len(t.packets), Hearings: len(t.hops)})
	}
	sort.Slice(out.HopHistogram, func(i, j int) bool { return out.HopHistogram[i].Hops < out.HopHistogram[j].Hops })

	for iata, t := range byArea {
		sort.Ints(t.hops)
		a := api.NodeReachArea{IATA: iata, Packets: len(t.packets), MinHops: t.hops[0], MedianHops: t.hops[len(t.hops)/2]}
		var points []Point
		for id := range areaObservers[iata] {
			if o, ok := in.Observers[id]; ok && o.Located && !o.Mobile {
				points = append(points, o.Pos)
			}
		}
		if len(points) > 0 && in.Node.Located {
			km := round(DistanceKm(in.Node.Pos, centreOf(points)), 1)
			a.Km = &km
		}
		out.Areas = append(out.Areas, a)
	}
	sort.Slice(out.Areas, func(i, j int) bool {
		if out.Areas[i].Packets != out.Areas[j].Packets {
			return out.Areas[i].Packets > out.Areas[j].Packets
		}
		return out.Areas[i].IATA < out.Areas[j].IATA
	})

	if !in.Node.Located {
		return out
	}
	var placed []api.NodeReachObserver
	for id, t := range byObserver {
		o, ok := in.Observers[id]
		if !ok || !o.Located || o.Mobile {
			continue
		}
		sort.Ints(t.hops)
		placed = append(placed, api.NodeReachObserver{ID: id, Name: o.Name, IATA: observerArea[id], Lat: round(o.Pos.Lat, 4), Lon: round(o.Pos.Lon, 4),
			Km: round(DistanceKm(in.Node.Pos, o.Pos), 1), MinHops: t.hops[0], Packets: len(t.packets)})
	}
	sort.Slice(placed, func(i, j int) bool {
		if placed[i].Km != placed[j].Km {
			return placed[i].Km > placed[j].Km
		}
		return placed[i].ID.String() < placed[j].ID.String()
	})
	if len(placed) == 0 {
		return out
	}
	far := placed[0].Km
	out.FarthestKm = &far
	// Farthest first, so the first observer met in a direction is that direction's farthest.
	found := map[string]api.NodeReachObserver{}
	for _, o := range placed {
		if o.Km <= 0 {
			continue
		}
		d := Direction(in.Node.Pos, Point{o.Lat, o.Lon})
		if _, ok := found[d]; !ok {
			found[d] = o
		}
	}
	for _, d := range compass {
		if o, ok := found[d]; ok {
			out.Directions = append(out.Directions, api.NodeReachDirection{Direction: d, Observer: o})
		}
	}
	if len(placed) > reachObservers {
		placed = placed[:reachObservers]
	}
	out.Observers = placed
	return out
}

// UsableSizes returns the hash sizes (1 to 3 bytes) at which no rival's key starts like the node's.
// A rival with a position further than MaxFromAreaKm from the node cannot be a first hop beside it.
func UsableSizes(node Node, rivals []Node) []int {
	var out []int
	for size := 1; size <= 3 && size <= len(node.Prefix); size++ {
		shared := false
		for _, r := range rivals {
			if r.ID == node.ID || len(r.Prefix) < size || string(r.Prefix[:size]) != string(node.Prefix[:size]) {
				continue
			}
			if r.Located && node.Located && DistanceKm(node.Pos, r.Pos) > MaxFromAreaKm {
				continue
			}
			shared = true
			break
		}
		if !shared {
			out = append(out, size)
		}
	}
	return out
}
