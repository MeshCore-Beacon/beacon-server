// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package crossings works out, from heard flood paths, which repeaters carry traffic between two
// groups of areas and how far a repeater's packets reach. It reads no database: callers hand it
// the rows.
package crossings

import (
	"math"
	"sort"
)

// MaxFromAreaKm is how far from every area a node may be and still be matched to a hop hash. An
// area's node list also holds far-off repeaters whose adverts were relayed there.
const MaxFromAreaKm = 300.0

const earthRadiusKm = 6371.0

// Point is a position in degrees.
type Point struct{ Lat, Lon float64 }

// Valid reports whether the coordinates are usable: in range and not the 0,0 placeholder.
func Valid(lat, lon float64) bool {
	if math.IsNaN(lat) || math.IsNaN(lon) || lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return false
	}
	return math.Abs(lat) >= 0.01 || math.Abs(lon) >= 0.01
}

// DistanceKm is the great-circle distance between two points.
func DistanceKm(a, b Point) float64 {
	const rad = math.Pi / 180
	dLat, dLon := (b.Lat-a.Lat)*rad, (b.Lon-a.Lon)*rad
	h := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(a.Lat*rad)*math.Cos(b.Lat*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * earthRadiusKm * math.Asin(math.Min(1, math.Sqrt(h)))
}

var compass = [8]string{"N", "NE", "E", "SE", "S", "SW", "W", "NW"}

// Direction is the 8-point compass direction from one point to another.
func Direction(from, to Point) string {
	const rad = math.Pi / 180
	dLon := (to.Lon - from.Lon) * rad
	y := math.Sin(dLon) * math.Cos(to.Lat*rad)
	x := math.Cos(from.Lat*rad)*math.Sin(to.Lat*rad) - math.Sin(from.Lat*rad)*math.Cos(to.Lat*rad)*math.Cos(dLon)
	deg := math.Mod(math.Atan2(y, x)/rad+360, 360)
	return compass[int(math.Floor((deg+22.5)/45))%8]
}

// centreOf is the median latitude and median longitude of the points, each taken on its own.
func centreOf(points []Point) Point {
	lat, lon := make([]float64, len(points)), make([]float64, len(points))
	for i, p := range points {
		lat[i], lon[i] = p.Lat, p.Lon
	}
	sort.Float64s(lat)
	sort.Float64s(lon)
	return Point{lat[len(lat)/2], lon[len(lon)/2]}
}

func round(v float64, places int) float64 {
	m := math.Pow(10, float64(places))
	return math.Round(v*m) / m
}
