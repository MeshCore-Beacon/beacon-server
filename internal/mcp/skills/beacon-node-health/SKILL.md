---
name: beacon-node-health
description: Judge whether a MeshCore node is up, quiet or failing, using its last-heard time, activity history and telemetry.
---

# Node health

1. Call `beacon_diagnose_node` with the node's name, UUID or key.
2. Compare `lastSeen` with the current time. Repeaters advert on a schedule, so hours of silence matter more for a repeater than for a companion that may simply be switched off.
3. Read the activity summary. For a longer view call `beacon_get_node_activity` with `range` `168h` and look for the hour the counts dropped.
4. If the node is polled, `telemetry.latestHour` is the most recent hourly average. Check how old it is before trusting battery or temperature.
5. Check `clockOutOfSync`. A wrong clock makes a node's own timestamps unreliable.

## Cautions

- "Not heard" can mean the node is down, or that the observers that used to hear it are down. Check the observers before blaming the node.
- `stale` and `possiblyForeign` are hints from the server, not verdicts.
- Neighbors are nodes heard next to this one in paths. They show past adjacency, not a live link.
