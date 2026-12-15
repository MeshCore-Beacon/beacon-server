---
name: beacon-routes
description: Look up known multi-hop routes in a MeshCore mesh, the evidence behind them, and trace runs that measured a path.
---

# Routes and traces

- List saved routes: `beacon_search_routes` with `iata`.
- Find a segment: add `from` and `to` hop hash prefixes (2 to 8 hex characters). `direction` `either` also searches the reverse.
- Across areas: give two or more IATA codes and set `crossArea` to true.
- Between two groups of areas (a pass, a strait): `beacon_analyze_crossings` with `sideA` and `sideB` for all flood traffic both ways; `beacon_list_area_carriers` for adverts one way.
- How far a repeater's packets get: `beacon_repeater_reach` with `node`.
- Evidence: `beacon_get_route_evidence` with the row's `iata` and `pathKey`.
- Traces: `beacon_search_traces`, then `beacon_get_trace` with the `traceTag`.

## Cautions

- A saved route is a hop sequence that was heard. It is not a promise that the path works now.
- Route search returns segments that contain the two hops, not only routes that start and end there.
- Crossings and reach only count hops whose hash names one repeater. Give the funnel, say what each share is a share of, and never call a busy repeater essential.
- Hop hashes collide. Say "a node matching hash ab12" unless the route names the node.
