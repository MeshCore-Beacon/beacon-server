---
name: beacon-routes
description: Look up known multi-hop routes in a MeshCore mesh, the evidence behind them, and trace runs that measured a path.
---

# Routes and traces

- List saved routes: `beacon_search_routes` with `iata`.
- Find a segment: add `from` and `to` hop hash prefixes (2 to 8 hex characters). `direction` `either` also searches the reverse.
- Across areas: give two or more IATA codes and set `crossArea` to true.
- Between two groups of areas (a pass, a strait): `beacon_analyze_area_links` with `areaA` and `areaB`: all flood traffic both ways, or adverts from A to B with `direction` `one_way`.
- How far a repeater's packets get: `beacon_get_repeater_reach` with `node`.
- Evidence: `beacon_get_route_evidence` with the row's `iata` and `pathKey`. Its cursor keeps the window of the first page.
- Traces: `beacon_get_traces` lists runs; give it a row's `traceTag` as `tag` for one in full.

## Cautions

- A saved route is a hop sequence that was heard. It is not a promise that the path works now.
- Route search returns segments that contain the two hops, not only routes that start and end there.
- Crossings and reach only count hops whose hash names one repeater. Give the funnel, say what each share is a share of, and never call a busy repeater essential.
- Hop hashes collide. Say "a node matching hash ab12" unless the route names the node.
