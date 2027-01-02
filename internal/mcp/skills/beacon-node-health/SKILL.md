---
name: beacon-node-health
description: Judge whether a MeshCore node is up, quiet or failing, using its last-heard time, activity history and telemetry.
---

# Node health

1. Call `beacon_get_node` with the node's name, UUID or key.
2. Compare `node.lastSeen` with the current time. It says when something was heard, not whether the node can be reached now. Repeaters advert on a schedule, so hours of silence matter more for a repeater than for a companion that may simply be switched off.
3. Read the activity summary. For a longer view call `beacon_get_node_history` with `kind` `activity` and `range` `168h` and look for the hour the counts dropped. `latestKnown` is the packet first heard most recently; `lastHeardAt` can be later, when an older packet was heard again. `quality.coverage` `partial` means part of the period is unknown.
4. `telemetry.latestHourAverage` averages an hour; `telemetry.latestSampleAt` is when the newest reading was taken. Check it before trusting battery or temperature.
5. Each part has a `status`: `no_samples` means nothing was recorded in its period, `unavailable` means the read failed and says nothing about the node. `unknown` means nothing was found but records are missing, so do not call the node silent. `excluded` means the only telemetry came from observers without advert evidence for the node; `includeUntrusted` in the telemetry history shows it. Wait `retryAfterSeconds`, when given, before asking again.
6. Check `clockOutOfSync`. A wrong clock makes a node's own timestamps unreliable.

## Cautions

- "Not heard" can mean the node is down, or that the observers that used to hear it are down. Check the observers before blaming the node.
- `stale` and `possiblyForeign` are hints from the server, not verdicts.
- Neighbors are nodes heard next to this one in paths. They show past adjacency, not a live link.
