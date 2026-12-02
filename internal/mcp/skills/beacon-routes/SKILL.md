---
name: beacon-routes
description: Look up known multi-hop routes in a MeshCore mesh, the evidence behind them, and trace runs that measured a path.
---

# Routes and traces

- List saved routes: `beacon_search_routes` with `iata`.
- Find a segment: add `from` and `to` hop hash prefixes (2 to 8 hex characters). `direction` `either` also searches the reverse.
- Across areas: give two or more IATA codes and set `crossArea` to true.
- Evidence: `beacon_get_route_evidence` with the row's `iata` and `pathKey`.
- Traces: `beacon_search_traces`, then `beacon_get_trace` with the `traceTag`.

## Cautions

- A saved route is a hop sequence that was heard. It is not a promise that the path works now.
- Route search returns segments that contain the two hops, not only routes that start and end there.
- Hop hashes collide. Say "a node matching hash ab12" unless the route names the node.
