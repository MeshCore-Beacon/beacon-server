// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	"encoding/hex"
	"math"
	"sort"
	"time"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	carrierMaxPackets    = 5000  // newest adverts read
	carrierMaxPaths      = 60000 // their paths
	carrierMaxHashes     = 40    // busiest path hashes matched to relays
	carrierMaxCandidates = 4000
	// carrierReachKm is how far from the named areas a relay may be and still be a candidate: an
	// area's short ids also hold relays whose adverts arrived from far away.
	carrierReachKm         = 300.0
	carrierShownCandidates = 5
)

type carrierPoint struct{ lat, lon float64 }

// carrierPath is one heard path of an advert from the "from" side.
type carrierPath struct {
	packet string
	sender uuid.UUID
	size   int
	path   []byte
}

type carrierCandidate struct {
	node   api.AreaCarrierNode
	prefix []byte
	near   bool // has a position within reach of the named areas
}

// ListAreaCarriers implements [api.Reader].
func (s *Store) ListAreaCarriers(ctx context.Context, q api.AreaCarrierQuery) (*api.AreaCarriers, error) {
	out := &api.AreaCarriers{FromIATAs: q.FromIATAs, ToIATAs: q.ToIATAs, Hours: q.Hours, Carriers: []api.AreaCarrier{}}
	all := append(append([]string{}, q.FromIATAs...), q.ToIATAs...)
	rows, err := s.q.ListIATACentres(ctx, all)
	if err != nil {
		return nil, err
	}
	centres := map[string]carrierPoint{}
	for _, r := range rows {
		if r.ApproxLat != nil && r.ApproxLng != nil {
			centres[r.Iata] = carrierPoint{*r.ApproxLat, *r.ApproxLng}
		}
	}
	// An area with no position of its own sits where its observers are.
	var missing []string
	for _, c := range all {
		if _, ok := centres[c]; !ok {
			missing = append(missing, c)
		}
	}
	if len(missing) > 0 {
		obs, err := s.q.ListAreaObserverPositions(ctx, sqlc.ListAreaObserverPositionsParams{Iatas: missing, MaxRows: carrierMaxCandidates})
		if err != nil {
			return nil, err
		}
		lat, lon := map[string][]float64{}, map[string][]float64{}
		for _, o := range obs {
			if o.Iata != nil && o.Latitude != nil && o.Longitude != nil && validCoordinate(*o.Latitude, *o.Longitude) {
				lat[*o.Iata], lon[*o.Iata] = append(lat[*o.Iata], *o.Latitude), append(lon[*o.Iata], *o.Longitude)
			}
		}
		for c := range lat {
			sort.Float64s(lat[c])
			sort.Float64s(lon[c])
			centres[c] = carrierPoint{lat[c][len(lat[c])/2], lon[c][len(lon[c])/2]}
		}
	}
	var from, to []carrierPoint
	for _, c := range q.FromIATAs {
		p, ok := centres[c]
		if !ok {
			return nil, api.ErrAreaWithoutPosition
		}
		from = append(from, p)
	}
	for _, c := range q.ToIATAs {
		p, ok := centres[c]
		if !ok {
			return nil, api.ErrAreaWithoutPosition
		}
		to = append(to, p)
	}

	since := time.Now().Add(-time.Duration(q.Hours) * time.Hour)
	heard, err := s.q.ListAreaCarrierPaths(ctx, sqlc.ListAreaCarrierPathsParams{ToIatas: q.ToIATAs,
		Since: pgtype.Timestamptz{Time: since, Valid: true}, MaxPackets: carrierMaxPackets, MaxRows: carrierMaxPaths})
	if err != nil {
		return nil, err
	}
	out.Truncated = len(heard) == carrierMaxPaths
	var paths []carrierPath
	for _, r := range heard {
		if r.Latitude == nil || r.Longitude == nil || !validCoordinate(*r.Latitude, *r.Longitude) {
			continue
		}
		// The sender counts for the "from" side when it is nearer to one of its areas than to any "to" area.
		p := carrierPoint{*r.Latitude, *r.Longitude}
		if nearestKm(p, from) >= nearestKm(p, to) {
			continue
		}
		size, hops := int(r.HashSize), int(r.HopCount)
		if size < 1 || size > 3 || hops < 1 || len(r.PathBytes) < size*hops {
			continue
		}
		paths = append(paths, carrierPath{packet: string(r.PacketHash), sender: r.SenderID, size: size, path: r.PathBytes[:size*hops]})
	}
	tally := tallyCarrierPaths(paths)
	out.Packets, out.Senders, out.MedianHops = tally.packets, tally.senders, tally.medianHops
	if len(tally.hashes) == 0 {
		return out, nil
	}
	first := map[byte]bool{}
	var firstBytes [][]byte
	for _, h := range tally.hashes {
		if !first[h.hash[0]] {
			first[h.hash[0]] = true
			firstBytes = append(firstBytes, []byte{h.hash[0]})
		}
	}
	found, err := s.q.ListCarrierCandidates(ctx, sqlc.ListCarrierCandidatesParams{Iatas: all, FirstBytes: firstBytes, MaxRows: carrierMaxCandidates})
	if err != nil {
		return nil, err
	}
	cands := make([]carrierCandidate, 0, len(found))
	for _, r := range found {
		c := carrierCandidate{node: api.AreaCarrierNode{ID: r.ID, Latitude: r.Latitude, Longitude: r.Longitude}, prefix: r.Prefix4}
		if r.Name != nil {
			c.node.Name = *r.Name
		}
		if r.Latitude != nil && r.Longitude != nil && validCoordinate(*r.Latitude, *r.Longitude) {
			p := carrierPoint{*r.Latitude, *r.Longitude}
			c.near = math.Min(nearestKm(p, from), nearestKm(p, to)) <= carrierReachKm
		} else {
			c.node.Latitude, c.node.Longitude = nil, nil
		}
		cands = append(cands, c)
	}
	out.Carriers = matchCarriers(tally, cands, q.Limit)
	return out, nil
}

type carrierHash struct {
	hash     []byte
	packets  int
	position float64 // mean place on the path, 0 at the sender's end
}

type carrierTally struct {
	packets, senders, medianHops int
	hashes                       []carrierHash // busiest first, at most carrierMaxHashes
}

// tallyCarrierPaths counts, for every path hash, the adverts that had it on a path.
func tallyCarrierPaths(paths []carrierPath) carrierTally {
	type seen struct {
		packets map[string]bool
		sum     float64
		n       int
	}
	packets, senders := map[string]int{}, map[uuid.UUID]bool{}
	hashes := map[string]*seen{}
	for _, p := range paths {
		hops := len(p.path) / p.size
		if hops > packets[p.packet] {
			packets[p.packet] = hops
		}
		senders[p.sender] = true
		for i := 0; i < hops; i++ {
			k := string(p.path[i*p.size : (i+1)*p.size])
			h := hashes[k]
			if h == nil {
				h = &seen{packets: map[string]bool{}}
				hashes[k] = h
			}
			h.packets[p.packet] = true
			if hops > 1 {
				h.sum += float64(i) / float64(hops-1)
			} else {
				h.sum += 0.5
			}
			h.n++
		}
	}
	t := carrierTally{packets: len(packets), senders: len(senders)}
	if len(packets) == 0 {
		return t
	}
	lengths := make([]int, 0, len(packets))
	for _, n := range packets {
		lengths = append(lengths, n)
	}
	sort.Ints(lengths)
	t.medianHops = lengths[len(lengths)/2]
	for k, h := range hashes {
		t.hashes = append(t.hashes, carrierHash{hash: []byte(k), packets: len(h.packets), position: h.sum / float64(h.n)})
	}
	sort.Slice(t.hashes, func(i, j int) bool {
		if t.hashes[i].packets != t.hashes[j].packets {
			return t.hashes[i].packets > t.hashes[j].packets
		}
		return string(t.hashes[i].hash) < string(t.hashes[j].hash)
	})
	if len(t.hashes) > carrierMaxHashes {
		t.hashes = t.hashes[:carrierMaxHashes]
	}
	return t
}

// matchCarriers ties each busy hash to a relay where it can and adds up the hashes of one relay.
func matchCarriers(t carrierTally, cands []carrierCandidate, limit int) []api.AreaCarrier {
	matching := func(hash []byte) []carrierCandidate {
		var out []carrierCandidate
		for _, c := range cands {
			if len(c.prefix) >= len(hash) && string(c.prefix[:len(hash)]) == string(hash) {
				out = append(out, c)
			}
		}
		return out
	}
	// Longer hashes first: one that names a single relay settles the shorter hash it starts with.
	settled := map[uuid.UUID]bool{}
	type entry struct {
		h     carrierHash
		match string
		node  *api.AreaCarrierNode
		cands []carrierCandidate
	}
	entries := make([]entry, len(t.hashes))
	order := make([]int, len(t.hashes))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return len(t.hashes[order[a]].hash) > len(t.hashes[order[b]].hash) })
	for _, i := range order {
		h := t.hashes[i]
		e := entry{h: h, match: "ambiguous"}
		found := matching(h.hash)
		var near, known []carrierCandidate
		for _, c := range found {
			if c.near {
				near = append(near, c)
			}
			if settled[c.node.ID] {
				known = append(known, c)
			}
		}
		switch {
		case len(found) == 1:
			e.match, e.node = "exact", &found[0].node
		case len(known) == 1:
			e.match, e.node = "likely", &known[0].node
		case len(near) == 1:
			e.match, e.node = "likely", &near[0].node
		default:
			e.cands = near
			if len(e.cands) == 0 {
				e.cands = found
			}
		}
		if e.node != nil && len(h.hash) > 1 {
			settled[e.node.ID] = true
		}
		entries[i] = e
	}
	byNode := map[uuid.UUID]int{}
	var out []api.AreaCarrier
	weight := map[int]float64{}
	for _, e := range entries {
		hash := hex.EncodeToString(e.h.hash)
		if e.node != nil {
			if i, ok := byNode[e.node.ID]; ok {
				// Hash sizes are per packet, so two hashes of one relay never count a packet twice.
				c := &out[i]
				c.Hashes = append(c.Hashes, hash)
				c.PathPosition = (c.PathPosition*weight[i] + e.h.position*float64(e.h.packets)) / (weight[i] + float64(e.h.packets))
				weight[i] += float64(e.h.packets)
				c.Packets += e.h.packets
				// One hash that names it outright is enough to know the relay is on these paths.
				if e.match == "exact" {
					c.Match = "exact"
				}
				continue
			}
			byNode[e.node.ID] = len(out)
		}
		c := api.AreaCarrier{Hashes: []string{hash}, Packets: e.h.packets, Match: e.match, Node: e.node, PathPosition: e.h.position}
		for i, cand := range e.cands {
			if i == carrierShownCandidates {
				break
			}
			c.Candidates = append(c.Candidates, cand.node)
		}
		weight[len(out)] = float64(e.h.packets)
		out = append(out, c)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Packets > out[j].Packets })
	if len(out) > limit {
		out = out[:limit]
	}
	for i := range out {
		out[i].Share = math.Round(1000*float64(out[i].Packets)/float64(t.packets)) / 1000
		out[i].PathPosition = math.Round(100*out[i].PathPosition) / 100
	}
	return out
}

func validCoordinate(lat, lon float64) bool {
	if lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return false
	}
	return math.Abs(lat) > 0.01 || math.Abs(lon) > 0.01
}

func nearestKm(p carrierPoint, to []carrierPoint) float64 {
	best := math.Inf(1)
	for _, t := range to {
		best = math.Min(best, greatCircleKm(p.lat, p.lon, t.lat, t.lon))
	}
	return best
}

func greatCircleKm(lat1, lon1, lat2, lon2 float64) float64 {
	const rad = math.Pi / 180
	dLat, dLon := (lat2-lat1)*rad, (lon2-lon1)*rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 6371 * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
}
