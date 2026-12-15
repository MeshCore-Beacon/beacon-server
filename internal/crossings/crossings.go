// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package crossings

import (
	"sort"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
)

const (
	top              = 12 // rows in each ranked list
	mapLinks         = 45
	mapCrossingLinks = 15
	mapLabels        = 12
)

// NoteMethod and NoteEssential go out with every crossing analysis.
const (
	NoteMethod    = "A packet counts as crossing when both sides heard it. Its starting side is the side that heard it with the fewest hops. Each hop hash is matched to a repeater only when it names exactly one known node on either side, so shared one-byte hashes are left out, not guessed. A bridge is two matched hops in a row that step from the starting side to the far side. A repeater's side is that of the nearest area, and an area is placed by where its own observers are."
	NoteEssential = "A repeater on most crossing paths is where the traffic went, not proof that it is essential: another route may exist and simply not have been used in this window."
	noteNoSides   = "One side has no observer with a known position, so the sides could not be told apart and no bridge links were worked out; the repeater counts still stand."
)

// Node is a node known in one of the areas.
type Node struct {
	ID      uuid.UUID
	Name    string
	Type    int16
	Prefix  []byte // start of the public key, up to 4 bytes
	Pos     Point
	Located bool
}

// Observer is where an observer sits, when that is known.
type Observer struct {
	Name    string
	Pos     Point
	Located bool
	Mobile  bool // rides in a vehicle: its position says nothing about its area
}

// Observation is one observer's report of a packet.
type Observation struct {
	Packet   string // raw packet hash
	IATA     string
	HashSize int
	HopCount int
	Path     []byte
	Observer uuid.UUID
}

// Input is everything Analyze reads.
type Input struct {
	SideA, SideB []string
	Since, Until time.Time
	Nodes        []Node
	Observers    map[uuid.UUID]Observer
	Rows         []Observation
	Notes        []string // added after the two fixed notes
}

func place(n *Node) api.CrossingPlace {
	p := api.CrossingPlace{ID: n.ID, Name: n.Name}
	if n.Located {
		lat, lon := round(n.Pos.Lat, 4), round(n.Pos.Lon, 4)
		p.Lat, p.Lon = &lat, &lon
	}
	if t := api.NodeTypeName(n.Type); t != "unknown" {
		p.Type = t
	}
	return p
}

type centre struct {
	side byte
	pos  Point
}

// Analyze counts, per packet, the repeaters and steps on the paths of packets both sides heard.
func Analyze(in Input) *api.Crossings {
	out := &api.Crossings{
		SideA: in.SideA, SideB: in.SideB, Since: in.Since.UnixMilli(), Until: in.Until.UnixMilli(),
		CrossingPoints: []api.CrossingRepeater{}, LastHopsBeforeCrossing: []api.CrossingRepeater{},
		Bridges: []api.CrossingBridge{}, Repeaters: []api.CrossingRepeater{},
		ShareOf: map[string]string{"crossingPoints": "packetsWithCrossingStepSeen", "bridges": "packetsWithCrossingStepSeen", "repeaters": "packetsWithMatchedPaths"},
		Notes:   append([]string{NoteMethod, NoteEssential}, in.Notes...),
	}
	aSet, bSet := map[string]bool{}, map[string]bool{}
	for _, c := range in.SideA {
		aSet[c] = true
	}
	for _, c := range in.SideB {
		bSet[c] = true
	}

	per := map[string][]Observation{}
	var order []string
	areaObservers := map[string]map[uuid.UUID]bool{}
	for _, r := range in.Rows {
		if _, ok := per[r.Packet]; !ok {
			order = append(order, r.Packet)
		}
		per[r.Packet] = append(per[r.Packet], r)
		if areaObservers[r.IATA] == nil {
			areaObservers[r.IATA] = map[uuid.UUID]bool{}
		}
		areaObservers[r.IATA][r.Observer] = true
	}

	// An area sits where its own observers are, not where its node list is.
	centres := areaCentres(areaObservers, in.Observers, func(iata string) byte {
		if aSet[iata] {
			return 'a'
		}
		return 'b'
	})
	hasA, hasB := false, false
	for _, c := range centres {
		hasA, hasB = hasA || c.side == 'a', hasB || c.side == 'b'
	}
	sidesKnown := hasA && hasB

	nodes := make([]*Node, 0, len(in.Nodes))
	seenNode := map[uuid.UUID]bool{}
	byHash := map[string][]int{}
	for i := range in.Nodes {
		n := &in.Nodes[i]
		if seenNode[n.ID] {
			continue
		}
		seenNode[n.ID] = true
		idx := len(nodes)
		nodes = append(nodes, n)
		if n.Located && len(centres) > 0 && nearest(n.Pos, centres) > MaxFromAreaKm {
			continue
		}
		for size := 1; size <= 3 && size <= len(n.Prefix); size++ {
			k := string(n.Prefix[:size])
			byHash[k] = append(byHash[k], idx)
		}
	}
	sides := map[int]byte{}
	sideOf := func(i int) byte {
		if s, ok := sides[i]; ok {
			return s
		}
		var s byte
		if n := nodes[i]; n.Located && sidesKnown {
			best := -1.0
			for _, c := range centres {
				if d := DistanceKm(n.Pos, c.pos); best < 0 || d < best {
					best, s = d, c.side
				}
			}
		}
		sides[i] = s
		return s
	}

	onPath, entering, leaving := map[int]int{}, map[int]int{}, map[int]int{}
	bridge, adjacent := map[[2]int]int{}, map[[2]int]int{}
	for _, packet := range order {
		obs := per[packet]
		lowA, lowB := -1, -1
		for _, o := range obs {
			if aSet[o.IATA] && (lowA < 0 || o.HopCount < lowA) {
				lowA = o.HopCount
			}
			if bSet[o.IATA] && (lowB < 0 || o.HopCount < lowB) {
				lowB = o.HopCount
			}
		}
		if lowA < 0 || lowB < 0 {
			continue
		}
		out.CrossingPackets++
		if lowA == lowB {
			out.UnclearDirection++
			continue
		}
		start, far := byte('a'), bSet
		if lowB < lowA {
			start, far = 'b', aSet
			out.BToA++
		} else {
			out.AToB++
		}
		seenNodes, seenLinks, seenAdjacent := map[int]bool{}, map[[2]int]bool{}, map[[2]int]bool{}
		for _, o := range obs {
			if !far[o.IATA] || o.HashSize < 1 || o.HashSize > 3 || len(o.Path) == 0 {
				continue
			}
			out.PathsRead++
			hops := min(o.HopCount, len(o.Path)/o.HashSize)
			prev, prevSide, crossed := -1, byte(0), false
			for i := 0; i < hops; i++ {
				out.HopsRead++
				ids := byHash[string(o.Path[i*o.HashSize:(i+1)*o.HashSize])]
				if len(ids) != 1 {
					prev = -1
					continue
				}
				out.HopsMatched++
				id := ids[0]
				seenNodes[id] = true
				s := sideOf(id)
				if !crossed && s != 0 && s != start && prev >= 0 && prevSide == start {
					seenLinks[[2]int{prev, id}] = true
					crossed = true
				}
				if prev >= 0 && prev != id {
					seenAdjacent[[2]int{prev, id}] = true
				}
				prev, prevSide = id, s
			}
		}
		if len(seenNodes) > 0 {
			out.PacketsWithMatchedPaths++
		}
		if len(seenLinks) > 0 {
			out.PacketsWithCrossingStepSeen++
		}
		for id := range seenNodes {
			onPath[id]++
		}
		into, outOf := map[int]bool{}, map[int]bool{}
		for l := range seenLinks {
			bridge[l]++
			outOf[l[0]], into[l[1]] = true, true
		}
		for id := range into {
			entering[id]++
		}
		for id := range outOf {
			leaving[id]++
		}
		for l := range seenAdjacent {
			adjacent[l]++
		}
	}
	if out.HopsRead > 0 {
		out.HopsMatchedShare = share(out.HopsMatched, out.HopsRead)
	}

	sideName := func(i int) string {
		switch sideOf(i) {
		case 'a':
			return "A"
		case 'b':
			return "B"
		}
		return "unknown"
	}
	less := func(a, b int) bool {
		if nodes[a].Name != nodes[b].Name {
			return nodes[a].Name < nodes[b].Name
		}
		return nodes[a].ID.String() < nodes[b].ID.String()
	}
	ranked := func(counts map[int]int) []int {
		ids := make([]int, 0, len(counts))
		for id := range counts {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool {
			if counts[ids[i]] != counts[ids[j]] {
				return counts[ids[i]] > counts[ids[j]]
			}
			return less(ids[i], ids[j])
		})
		return ids
	}
	cut := func(ids []int) []int {
		if len(ids) > top {
			return ids[:top]
		}
		return ids
	}
	for _, id := range cut(ranked(entering)) {
		out.CrossingPoints = append(out.CrossingPoints, api.CrossingRepeater{CrossingPlace: place(nodes[id]),
			Role: "first hop on the far side", Packets: entering[id], Share: share(entering[id], out.PacketsWithCrossingStepSeen)})
	}
	for _, id := range cut(ranked(leaving)) {
		out.LastHopsBeforeCrossing = append(out.LastHopsBeforeCrossing, api.CrossingRepeater{CrossingPlace: place(nodes[id]),
			Packets: leaving[id], Share: share(leaving[id], out.PacketsWithCrossingStepSeen)})
	}
	for _, id := range cut(ranked(onPath)) {
		out.Repeaters = append(out.Repeaters, api.CrossingRepeater{CrossingPlace: place(nodes[id]),
			Side: sideName(id), Packets: onPath[id], Share: share(onPath[id], out.PacketsWithMatchedPaths)})
	}
	links := make([][2]int, 0, len(bridge))
	for l := range bridge {
		links = append(links, l)
	}
	sortLinks(links, func(l [2]int) int { return bridge[l] }, less)
	if len(links) > top {
		links = links[:top]
	}
	for _, l := range links {
		b := api.CrossingBridge{From: place(nodes[l[0]]), To: place(nodes[l[1]]), Packets: bridge[l], Share: share(bridge[l], out.PacketsWithCrossingStepSeen)}
		if nodes[l[0]].Located && nodes[l[1]].Located {
			km := round(DistanceKm(nodes[l[0]].Pos, nodes[l[1]].Pos), 1)
			b.Km = &km
		}
		out.Bridges = append(out.Bridges, b)
	}
	out.Map = pathMap(nodes, adjacent, bridge, onPath, entering, sideName, less)
	if !sidesKnown && out.CrossingPackets > 0 {
		out.Notes = append(out.Notes, noteNoSides)
	}
	return out
}

// areaCentres places each area at the median of its own placed, fixed observers, in code order.
func areaCentres(areaObservers map[string]map[uuid.UUID]bool, observers map[uuid.UUID]Observer, side func(string) byte) []centre {
	iatas := make([]string, 0, len(areaObservers))
	for c := range areaObservers {
		iatas = append(iatas, c)
	}
	sort.Strings(iatas)
	var out []centre
	for _, c := range iatas {
		var points []Point
		for id := range areaObservers[c] {
			if o, ok := observers[id]; ok && o.Located && !o.Mobile {
				points = append(points, o.Pos)
			}
		}
		if len(points) > 0 {
			out = append(out, centre{side(c), centreOf(points)})
		}
	}
	return out
}

func nearest(p Point, centres []centre) float64 {
	best := -1.0
	for _, c := range centres {
		if d := DistanceKm(p, c.pos); best < 0 || d < best {
			best = d
		}
	}
	return best
}

// share is n/of to three places, 0 when there is nothing to take a share of.
func share(n, of int) float64 {
	if of <= 0 {
		return 0
	}
	return round(float64(n)/float64(of), 3)
}

func sortLinks(links [][2]int, count func([2]int) int, less func(a, b int) bool) {
	sort.Slice(links, func(i, j int) bool {
		a, b := links[i], links[j]
		if count(a) != count(b) {
			return count(a) > count(b)
		}
		if a[0] != b[0] {
			return less(a[0], b[0])
		}
		return less(a[1], b[1])
	})
}

// pathMap picks the busiest links between adjacent matched hops, crossing steps first, and numbers
// the nodes on them with the crossing points first. Nil when no link can be drawn.
func pathMap(nodes []*Node, adjacent, bridge map[[2]int]int, onPath, entering map[int]int, sideName func(int) string, less func(a, b int) bool) *api.CrossingMap {
	packets, crossing := map[[2]int]int{}, map[[2]int]bool{}
	for l, n := range adjacent {
		if !nodes[l[0]].Located || !nodes[l[1]].Located {
			continue
		}
		k := l
		if nodes[l[1]].ID.String() < nodes[l[0]].ID.String() {
			k = [2]int{l[1], l[0]}
		}
		packets[k] += n
		if bridge[l] > 0 {
			crossing[k] = true
		}
	}
	var steps, rest [][2]int
	for k := range packets {
		if crossing[k] {
			steps = append(steps, k)
		} else {
			rest = append(rest, k)
		}
	}
	count := func(l [2]int) int { return packets[l] }
	sortLinks(steps, count, less)
	sortLinks(rest, count, less)
	if len(steps) > mapCrossingLinks {
		steps = steps[:mapCrossingLinks]
	}
	if room := mapLinks - len(steps); len(rest) > room {
		rest = rest[:room]
	}
	chosen := append(steps, rest...)
	if len(chosen) == 0 {
		return nil
	}
	m := &api.CrossingMap{}
	used := map[int]bool{}
	var ids []int
	for _, l := range chosen {
		m.Links = append(m.Links, api.CrossingMapLink{From: nodes[l[0]].ID, To: nodes[l[1]].ID, Packets: packets[l], Crossing: crossing[l]})
		for _, id := range l {
			if !used[id] {
				used[id] = true
				ids = append(ids, id)
			}
		}
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := ids[i], ids[j]
		if entering[a] != entering[b] {
			return entering[a] > entering[b]
		}
		if onPath[a] != onPath[b] {
			return onPath[a] > onPath[b]
		}
		return less(a, b)
	})
	for i, id := range ids {
		n := api.CrossingMapNode{ID: nodes[id].ID, Name: nodes[id].Name, Lat: round(nodes[id].Pos.Lat, 4), Lon: round(nodes[id].Pos.Lon, 4),
			Side: sideName(id), Packets: onPath[id], Crossings: entering[id]}
		if i < mapLabels {
			n.Label = i + 1
		}
		m.Nodes = append(m.Nodes, n)
	}
	return m
}
